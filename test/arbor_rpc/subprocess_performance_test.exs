defmodule Arbor.RPC.SubprocessPerformanceTest do
  # Order-of-magnitude guards, not benchmarks: each bound is many times what
  # the path takes on an idle machine, so only a structural regression (a
  # stalled drain, a lost wake, per-write contention) fails it. Measure with
  # `mix run scripts/bench_subprocess.exs`.
  #
  # Wall-clock bounds do not belong in a gating run on a shared runner, so
  # these are excluded by default: `mix test --only performance`.
  use ExUnit.Case, async: false

  @moduletag :performance

  alias Arbor.RPC.{FramedStream, Subprocess}

  @line String.duplicate("x", 200) <> "\n"

  test "opening and closing a child is fast" do
    times =
      for _ <- 1..10 do
        timed(fn ->
          {:ok, handle} = Subprocess.open(["/bin/cat"])
          :ok = Subprocess.close(handle)
        end)
      end

    assert median(times) < 500, "open+close took #{median(times)} ms (median)"
  end

  test "a sequential write and an echo round trip stay far below a millisecond budget" do
    {:ok, handle} = Subprocess.open(["/bin/cat"])
    on_exit(fn -> Subprocess.close(handle) end)

    times =
      for _ <- 1..500 do
        timed(fn ->
          :ok = Subprocess.write(handle, @line)
          {:ok, _frame} = FramedStream.next(handle, 5_000)
        end)
      end

    assert median(times) < 10, "echo round trip took #{median(times)} ms (median)"
  end

  # Before 1.0.0-rc.5 a burst this size waited on several 25 ms maintenance
  # ticks and took hundreds of milliseconds.
  test "many processes writing at once are admitted without stalling" do
    writers = 128

    {:ok, handle} =
      Subprocess.open(["/bin/sh", "-c", "cat > /dev/null"], max_pending_writes: writers)

    on_exit(fn -> Subprocess.close(handle) end)

    rounds =
      for _ <- 1..10 do
        test = self()

        pids =
          for _ <- 1..writers do
            spawn(fn ->
              receive do
                :go -> send(test, {:written, Subprocess.write(handle, @line)})
              end
            end)
          end

        timed(fn ->
          Enum.each(pids, &send(&1, :go))
          for _ <- 1..writers, do: assert_receive({:written, :ok}, 5_000)
        end)
      end

    assert median(rounds) < 100,
           "#{writers} concurrent writes took #{median(rounds)} ms (median of 10 rounds)"
  end

  test "child output is delivered at a useful rate" do
    bytes = 16 * 1_048_576
    line = String.duplicate("y", 1023)

    {:ok, handle} =
      Subprocess.open(["/bin/sh", "-c", "yes #{line} | head -c #{bytes}"])

    on_exit(fn -> Subprocess.close(handle) end)

    {received, elapsed} =
      timed_result(fn ->
        Stream.repeatedly(fn -> FramedStream.next(handle, 10_000) end)
        |> Enum.reduce_while(0, fn
          {:ok, frame}, total -> {:cont, total + byte_size(frame) + 1}
          {:closed, _reason, _remainder}, total -> {:halt, total}
        end)
      end)

    assert received == bytes
    rate = bytes / 1_048_576 / (elapsed / 1000)
    assert rate > 4, "output arrived at #{Float.round(rate, 1)} MiB/s"
  end

  defp timed(fun), do: fun |> timed_result() |> elem(1)

  defp timed_result(fun) do
    started = System.monotonic_time(:microsecond)
    result = fun.()
    {result, (System.monotonic_time(:microsecond) - started) / 1000}
  end

  defp median(times), do: times |> Enum.sort() |> Enum.at(div(length(times), 2))
end
