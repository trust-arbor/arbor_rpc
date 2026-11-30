defmodule Arbor.RPC.FuzzTest do
  # Seeded random input for the parsers that read bytes an owner does not
  # control: helper packets, child output frames and JSON-RPC messages.
  use ExUnit.Case, async: true

  alias Arbor.RPC.{Framing, JSONRPC, StdioFraming}
  alias Arbor.RPC.Internal.LineBuffer
  alias Arbor.RPC.Subprocess.NativeProtocol

  @cases 5_000

  setup do
    :rand.seed(:exsss, {101, 202, 303})
    :ok
  end

  test "the helper packet decoder never raises and never accepts a foreign token" do
    token = 0x0102030405060708
    foreign = 0xF1F2F3F4F5F6F7F8

    valid = [
      <<2, ?D, token::64, 1::64, "data">>,
      <<2, ?O, token::64, 7::32>>,
      <<2, ?F, token::64>>,
      <<2, ?W, token::64, 3::64, 0>>,
      <<2, ?R, token::64, 1, 1, 0::signed-32, 2::32, 42::32>>,
      <<2, ?E, token::64, 4>>
    ]

    for _ <- 1..@cases do
      packet = mutate(Enum.random(valid))

      assert match?({:ok, _event}, NativeProtocol.decode(packet, token)) or
               match?({:error, _reason}, NativeProtocol.decode(packet, token))

      # Whatever the bytes, a packet is never an event for another child. No
      # single-byte mutation turns the token into this one.
      refute match?({:ok, _event}, NativeProtocol.decode(packet, foreign)),
             "accepted #{inspect(packet)} for a foreign token"

      assert match?({:ok, {:started, _, _, _, _, _}}, NativeProtocol.decode(packet, nil)) or
               match?({:error, _reason}, NativeProtocol.decode(packet, nil))
    end
  end

  test "any chunking of any bytes frames like one split on LF, within the limit" do
    for _ <- 1..div(@cases, 5) do
      limit = Enum.random([1, 2, 7, 64, 1024])
      stream = random_stream()
      parts = :binary.split(stream, "\n", [:global])
      {complete, [remainder]} = Enum.split(parts, -1)
      first_oversized = Enum.find_index(parts, &(byte_size(&1) > limit))

      collect = fn frame, frames -> {:ok, [frame | frames]} end

      result =
        Enum.reduce_while(chunks(stream), {Framing.new(max_frame_bytes: limit), []}, fn chunk,
                                                                                        {decoder,
                                                                                         frames} ->
          case Framing.reduce(decoder, chunk, frames, collect) do
            {:ok, frames, decoder} -> {:cont, {decoder, frames}}
            {:error, :frame_too_large, frames, _decoder} -> {:halt, {:error, frames}}
          end
        end)

      case {first_oversized, result} do
        {nil, {decoder, frames}} ->
          assert Enum.reverse(frames) == complete
          assert Framing.remainder(decoder) == remainder

        {index, {:error, frames}} ->
          # Exactly the frames before the oversized one, unaltered.
          assert Enum.reverse(frames) == Enum.take(complete, index)

        {index, {_decoder, _frames}} ->
          flunk("frame #{index} exceeds #{limit} bytes but was accepted")
      end
    end
  end

  test "JSON-RPC parsing and line draining never raise on arbitrary bytes or terms" do
    shapes = [:request, :notification, :result, :error, :batch]

    for _ <- 1..@cases do
      bytes = random_stream()

      case JSONRPC.parse_unvalidated(bytes) do
        {:error, :invalid_message} -> :ok
        parsed -> assert elem(parsed, 0) in shapes
      end

      term = random_term(3)

      case JSONRPC.parse_unvalidated(term) do
        {:error, :invalid_message} -> :ok
        parsed -> assert elem(parsed, 0) in shapes
      end

      assert {messages, invalid, partial} = LineBuffer.drain_json(bytes)
      assert is_list(messages) and is_list(invalid) and is_binary(partial)
      assert is_binary(StdioFraming.strip_bom(bytes))
    end
  end

  defp mutate(packet) do
    case :rand.uniform(6) do
      1 ->
        packet

      2 ->
        binary_part(packet, 0, :rand.uniform(byte_size(packet) + 1) - 1)

      3 ->
        packet <> :rand.bytes(:rand.uniform(24))

      4 ->
        index = :rand.uniform(byte_size(packet)) - 1
        <<head::binary-size(^index), _byte, rest::binary>> = packet
        <<head::binary, :rand.uniform(256) - 1, rest::binary>>

      5 ->
        :rand.bytes(:rand.uniform(40) - 1)

      6 ->
        <<2, Enum.random(~c"SDWOFRE"), :rand.bytes(:rand.uniform(40) - 1)::binary>>
    end
  end

  # Bytes weighted towards the ones framing and JSON care about.
  defp random_stream do
    alphabet = [
      "\n",
      "\n",
      "\r",
      "{",
      "}",
      "[",
      "]",
      "\"",
      ":",
      ",",
      " ",
      "a",
      "1",
      <<0xEF, 0xBB, 0xBF>>,
      <<0xFF>>,
      "é",
      <<0>>,
      ~s({"jsonrpc":"2.0","method":"m","id":1}),
      ~s({"jsonrpc":"2.0","result":null,"id":"x"})
    ]

    for _ <- 1..(:rand.uniform(24) - 1)//1, into: "", do: Enum.random(alphabet)
  end

  defp chunks(""), do: []

  defp chunks(stream) do
    size = :rand.uniform(byte_size(stream))
    <<chunk::binary-size(^size), rest::binary>> = stream
    [chunk | chunks(rest)]
  end

  defp random_term(0), do: Enum.random([nil, 1, "x", "2.0", true, 1.5])

  defp random_term(depth) do
    keys = ["jsonrpc", "method", "params", "id", "result", "error", "other"]

    case :rand.uniform(4) do
      1 -> random_term(0)
      2 -> for _ <- 1..(:rand.uniform(3) - 1)//1, do: random_term(depth - 1)
      _ -> Map.new(Enum.take_random(keys, :rand.uniform(5)), &{&1, random_term(depth - 1)})
    end
  end
end
