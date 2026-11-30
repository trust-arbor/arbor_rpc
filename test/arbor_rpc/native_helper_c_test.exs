defmodule Arbor.RPC.NativeHelperCTest do
  # Runs the helper's C-level suites against the helper this build installed.
  use ExUnit.Case, async: false
  alias Arbor.RPC.Subprocess.NativeBackend

  @moduletag timeout: 120_000
  @native Path.expand("../support/native", __DIR__)

  setup_all do
    directory =
      Path.join(System.tmp_dir!(), "arbor_native_c_#{System.unique_integer([:positive])}")

    File.mkdir_p!(directory)
    on_exit(fn -> File.rm_rf!(directory) end)
    {:ok, directory: directory}
  end

  test "post-reap group probes never signal an occupied or reused group", %{
    directory: directory
  } do
    binary = compile!(directory, "post_reap_invariant_test.c")
    assert {output, 0} = System.cmd(binary, [], stderr_to_stdout: true)
    assert output =~ "zero signals"
  end

  if is_nil(System.find_executable("python3")), do: @tag(skip: "python3 is unavailable")

  test "native protocol and cleanup state machine", %{directory: directory} do
    vendor = compile!(directory, "vendor_fixture.c")
    assert {:ok, helper} = NativeBackend.helper_path()

    {output, status} =
      System.cmd("python3", ["-B", Path.join(@native, "test_native_protocol.py")],
        env: [{"ARBOR_RPC_HELPER", helper}, {"ARBOR_RPC_VENDOR_FIXTURE", vendor}],
        stderr_to_stdout: true
      )

    assert status == 0, output
  end

  # On macOS, kill returns EPERM for a child that is exiting but not yet
  # waitable. The race is narrow (about one run in twenty before the fix), so
  # the case that meets it is repeated; twenty runs catch a regression about
  # two times in three. Linux never returns that error.
  cond do
    :os.type() != {:unix, :darwin} -> @tag skip: "the exiting-child EPERM is macOS only"
    is_nil(System.find_executable("python3")) -> @tag skip: "python3 is unavailable"
    true -> :ok
  end

  @tag timeout: 120_000
  test "a child that exits as cleanup signals it is still confirmed", %{directory: directory} do
    vendor = compile!(directory, "vendor_fixture.c")
    assert {:ok, helper} = NativeBackend.helper_path()
    name = "BrokerTests.test_targeted_group_absence_does_not_claim_escaped_descendant_cleanup"

    # Each run takes about a second: the fixture's descendant lives that long.
    for _ <- 1..20 do
      {output, status} =
        System.cmd("python3", ["-B", Path.join(@native, "test_native_protocol.py"), name],
          env: [{"ARBOR_RPC_HELPER", helper}, {"ARBOR_RPC_VENDOR_FIXTURE", vendor}],
          stderr_to_stdout: true
        )

      assert status == 0, output
    end
  end

  if is_nil(System.find_executable("python3")), do: @tag(skip: "python3 is unavailable")

  # Malformed, stale and truncated owner commands against a sanitizer build of
  # the shipped helper. ARBOR_RPC_FUZZ_CASES and ARBOR_RPC_FUZZ_SEED widen it.
  test "seeded protocol fuzzing finds no crash, leak of raw data or surviving child", %{
    directory: directory
  } do
    helper = sanitizer_helper(directory)

    {output, status} =
      System.cmd("python3", ["-B", Path.join(@native, "fuzz_native_protocol.py")],
        # Leak detection needs ptrace, which some CI containers deny, and a
        # helper that is exiting has nothing left to leak.
        env: [{"ARBOR_RPC_HELPER", helper}, {"ASAN_OPTIONS", "detect_leaks=0"}],
        stderr_to_stdout: true
      )

    assert status == 0, output
  end

  # Address and undefined-behaviour sanitizers where the compiler has them;
  # otherwise the installed helper, which still has to behave.
  defp sanitizer_helper(directory) do
    binary = Path.join(directory, "subprocess_helper_sanitized")
    source = Path.expand("../../c_src/subprocess_helper.c", __DIR__)

    flags =
      ~w(-std=c17 -O1 -g -Wall -Wextra -pedantic -fsanitize=address,undefined) ++
        ~w(-fno-sanitize-recover=all -fno-omit-frame-pointer)

    compiler = System.find_executable(System.get_env("CC") || "cc")

    with true <- is_binary(compiler),
         {_output, 0} <-
           System.cmd(compiler, flags ++ [source, "-o", binary], stderr_to_stdout: true) do
      binary
    else
      _no_compiler_or_no_sanitizer ->
        {:ok, installed} = NativeBackend.helper_path()
        installed
    end
  end

  defp compile!(directory, source) do
    binary = Path.join(directory, Path.rootname(source))

    assert {_, 0} =
             System.cmd(
               "cc",
               ~w(-std=c17 -O2 -Wall -Wextra -Werror -pedantic) ++
                 [Path.join(@native, source), "-o", binary],
               stderr_to_stdout: true
             )

    binary
  end
end
