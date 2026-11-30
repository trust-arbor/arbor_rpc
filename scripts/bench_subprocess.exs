# Subprocess benchmarks: `mix run scripts/bench_subprocess.exs`.
# Prints medians and tails for the paths a JSON-RPC client exercises. Compare
# runs on the same idle machine; the numbers are not portable.
alias Arbor.RPC.{FramedStream, Subprocess}

timed = fn fun ->
  started = System.monotonic_time(:microsecond)
  result = fun.()
  {(System.monotonic_time(:microsecond) - started) / 1000, result}
end

percentile = fn times, fraction ->
  sorted = Enum.sort(times)
  sorted |> Enum.at(min(length(sorted) - 1, floor(length(sorted) * fraction))) |> Float.round(3)
end

line = String.duplicate("x", 200) <> "\n"

open_close =
  for _ <- 1..20 do
    {opened, {:ok, handle}} = timed.(fn -> Subprocess.open(["/bin/cat"]) end)
    {closed, :ok} = timed.(fn -> Subprocess.close(handle) end)
    {opened, closed}
  end

IO.puts(
  "open        p50 #{percentile.(Enum.map(open_close, &elem(&1, 0)), 0.5)} ms, " <>
    "close p50 #{percentile.(Enum.map(open_close, &elem(&1, 1)), 0.5)} ms"
)

{:ok, echo} = Subprocess.open(["/bin/cat"])

round_trips =
  for _ <- 1..2000 do
    {time, _} =
      timed.(fn ->
        :ok = Subprocess.write(echo, line)
        {:ok, _frame} = FramedStream.next(echo, 5_000)
      end)

    time
  end

IO.puts(
  "echo 200 B  p50 #{percentile.(round_trips, 0.5)} ms, p99 #{percentile.(round_trips, 0.99)} ms"
)

Subprocess.close(echo)

for writers <- [1, 16, 64, 128] do
  {:ok, sink} = Subprocess.open(["/bin/sh", "-c", "cat > /dev/null"], max_pending_writes: writers)

  rounds =
    for _ <- 1..20 do
      parent = self()

      pids =
        for _ <- 1..writers do
          spawn(fn ->
            receive do
              :go -> send(parent, {:written, Subprocess.write(sink, line)})
            end
          end)
        end

      {time, results} =
        timed.(fn ->
          Enum.each(pids, &send(&1, :go))

          for _ <- 1..writers do
            receive do
              {:written, result} -> result
            end
          end
        end)

      {time, Enum.count(results, &(&1 != :ok))}
    end

  IO.puts(
    "burst #{String.pad_leading(Integer.to_string(writers), 3)}   " <>
      "p50 #{percentile.(Enum.map(rounds, &elem(&1, 0)), 0.5)} ms per round, " <>
      "max #{percentile.(Enum.map(rounds, &elem(&1, 0)), 1.0)} ms, " <>
      "errors #{rounds |> Enum.map(&elem(&1, 1)) |> Enum.sum()}"
  )

  Subprocess.close(sink)
end

for writers <- [1, 8] do
  {:ok, sink} = Subprocess.open(["/bin/sh", "-c", "cat > /dev/null"])
  stop = System.monotonic_time(:millisecond) + 2_000
  parent = self()

  for _ <- 1..writers do
    spawn(fn ->
      count =
        Stream.repeatedly(fn -> Subprocess.write(sink, line) end)
        |> Enum.reduce_while(0, fn result, count ->
          if System.monotonic_time(:millisecond) > stop,
            do: {:halt, count},
            else: {:cont, count + if(result == :ok, do: 1, else: 0)}
        end)

      send(parent, {:count, count})
    end)
  end

  total =
    for _ <- 1..writers, reduce: 0 do
      total ->
        receive do
          {:count, count} -> total + count
        end
    end

  IO.puts("sustained #{writers} writer(s)  #{div(total, 2)} writes/s")
  Subprocess.close(sink)
end

megabytes = 64
payload = String.duplicate("y", 1023)

{:ok, source} =
  Subprocess.open(["/bin/sh", "-c", "yes #{payload} | head -c #{megabytes * 1_048_576}"])

{time, received} =
  timed.(fn ->
    Stream.repeatedly(fn -> FramedStream.next(source, 10_000) end)
    |> Enum.reduce_while(0, fn
      {:ok, frame}, total -> {:cont, total + byte_size(frame) + 1}
      _closed, total -> {:halt, total}
    end)
  end)

IO.puts("output      #{Float.round(received / 1_048_576 / (time / 1000), 1)} MiB/s")
Subprocess.close(source)
