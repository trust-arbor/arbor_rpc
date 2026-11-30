defmodule Arbor.RPC.Subprocess.WriteAdmission do
  @moduledoc false

  # Each write is one ETS row, `{token, charge, entry}`. Its phase is an atomics
  # cell that fences reservation, payload publication, physical submission and
  # abandonment: -2: reserving, -1: reserved, 0: published, 1: executing,
  # 2: conclusive, 3: abandoned, 4: uncertain physical outcome. Only 2/3 can
  # release retained credit, and `:ets.take/2` makes that release happen once.
  #
  # The pending count and bytes are the rows themselves, not counters beside
  # them, so a producer killed at any point leaves either no row or a row the
  # Actor's maintenance removes; credit cannot leak. A producer inserts its row
  # and then counts every row. Of two producers racing for the last credit, the
  # later one always sees the earlier one's row, so the limits are never
  # exceeded; both can be refused.
  #
  # Two flags sit in an atomics array: 1: sealed, 2: a drain wake is queued.
  @maintenance_count 32
  @reserve_attempts 64
  @maintenance_ms 5
  @sealed 1
  @wake 2

  def new(generation, limits) do
    table = :ets.new(__MODULE__, [:set, :public, read_concurrency: true, write_concurrency: true])

    :ets.insert(
      table,
      {:limits, generation, limits.max_pending_writes, limits.max_pending_write_bytes,
       limits.max_write_bytes, :atomics.new(2, signed: true)}
    )

    table
  end

  def submit(table, actor, generation, data, deadline) do
    reply = :erlang.alias()
    monitor = Process.monitor(actor)
    token = make_ref()

    try do
      with {:ok, size, limits} <- size(table, generation, data),
           {:ok, entry} <- reserve(table, limits, token, reply, deadline, size),
           :ok <- publish(table, actor, token, entry, data, deadline) do
        await(table, token, reply, monitor, actor, deadline)
      end
    after
      :erlang.unalias(reply)
      abandon(table, token)
      Process.demonitor(monitor, [:flush])
      flush(token)
    end
  catch
    :error, :badarg -> {:error, :closed}
  end

  defp size(table, generation, data) do
    case :ets.lookup(table, :limits) do
      [{:limits, ^generation, _count, _bytes, maximum, _budget} = limits] ->
        with {:ok, size} <- iodata_size(data) do
          if size <= maximum, do: {:ok, size, limits}, else: {:error, :write_too_large}
        end

      _ ->
        {:error, :stale_generation}
    end
  catch
    :error, :badarg -> {:error, :closed}
  end

  defp iodata_size(data) do
    {:ok, :erlang.iolist_size(data)}
  catch
    :error, :badarg -> {:error, :invalid_iodata}
  end

  defp reserve(table, limits, token, reply, deadline, size) do
    {:limits, _generation, count_limit, byte_limit, _maximum, flags} = limits
    phase = :atomics.new(2, signed: true)
    :atomics.put(phase, 1, -2)

    entry = %{
      producer: self(),
      reply: reply,
      deadline: deadline,
      phase: phase,
      data: nil,
      bytes: size,
      order: System.unique_integer([:monotonic, :positive])
    }

    charge = size + :erlang.external_size({token, %{entry | bytes: 9_223_372_036_854_775_807}})
    entry = %{entry | bytes: charge}
    fits? = fn {count, bytes} -> count <= count_limit and bytes <= byte_limit end
    {count, bytes} = total(rows(table))

    cond do
      expired?(deadline) ->
        {:error, :timeout}

      sealed?(flags) ->
        {:error, :closed}

      # Refused without a row when there is plainly no room.
      not fits?.({count + 1, bytes + charge}) ->
        {:error, :backpressure}

      true ->
        :ets.insert(table, {token, charge, entry})
        confirm(table, token, entry, fits?, flags, @reserve_attempts)
    end
  end

  # Admitted only when every row in the table, this one included, fits. A
  # reservation that does not fit even without the reservations newer than it
  # withdraws at once. One that only those newer reservations push over the
  # limit waits for them to withdraw and looks again, so a burst racing for
  # the last credits fills them instead of refusing every caller.
  defp confirm(table, token, entry, fits?, flags, attempts) do
    rows = rows(table)

    # Rows that stand ahead of this one: not the reservations newer than it,
    # and not rows already finished or withdrawn whose removal is under way.
    ahead =
      Enum.reject(rows, fn {_charge, row} ->
        phase = :atomics.get(row.phase, 1)
        phase in [2, 3] or (phase == -2 and row.order > entry.order)
      end)

    cond do
      expired?(entry.deadline) ->
        abandon(table, token)
        {:error, :timeout}

      fits?.(total(rows)) ->
        cond do
          # A seal that missed this row leaves it to its producer.
          sealed?(flags) ->
            abandon(table, token)
            {:error, :closed}

          :atomics.compare_exchange(entry.phase, 1, -2, -1) == :ok ->
            {:ok, entry}

          # Maintenance retired the row: sealed, or its deadline passed.
          true ->
            abandon(table, token)
            if sealed?(flags), do: {:error, :closed}, else: {:error, :timeout}
        end

      attempts > 0 and fits?.(total(ahead)) ->
        :erlang.yield()
        confirm(table, token, entry, fits?, flags, attempts - 1)

      true ->
        abandon(table, token)
        {:error, :backpressure}
    end
  end

  # Every row counts, including one still being reserved.
  defp rows(table),
    do:
      :ets.select(table, [{{:"$1", :"$2", :"$3"}, [{:is_reference, :"$1"}], [{{:"$2", :"$3"}}]}])

  defp total(rows),
    do:
      Enum.reduce(rows, {0, 0}, fn {charge, _row}, {count, bytes} ->
        {count + 1, bytes + charge}
      end)

  defp publish(table, actor, token, entry, data, deadline) do
    binary = IO.iodata_to_binary(data)

    binary =
      if :binary.referenced_byte_size(binary) > byte_size(binary),
        do: :binary.copy(binary),
        else: binary

    flags = flags(table)

    result =
      cond do
        sealed?(flags) -> {:error, :closed}
        expired?(deadline) -> {:error, :timeout}
        :atomics.get(entry.phase, 1) != -1 -> {:error, :timeout}
        # False when the row was already released.
        :ets.update_element(table, token, {3, %{entry | data: binary}}) -> :ok
        true -> {:error, :timeout}
      end

    cond do
      result != :ok ->
        abandon(table, token)
        result

      expired?(deadline) or :atomics.compare_exchange(entry.phase, 1, -1, 0) != :ok ->
        abandon(table, token)
        if sealed?(flags), do: {:error, :closed}, else: {:error, :timeout}

      # A seal that read this entry before it was published did not retire
      # it. Unless the Actor has already claimed it, retire it here.
      sealed?(flags) and :atomics.compare_exchange(entry.phase, 1, 0, 3) == :ok ->
        release(table, token)
        {:error, :closed}

      true ->
        wake(table, actor)
        :ok
    end
  end

  defp await(table, token, reply, monitor, actor, deadline) do
    receive do
      {:arbor_rpc_write, ^token, result} ->
        if expired?(deadline), do: {:error, :timeout}, else: result

      {:DOWN, ^monitor, :process, ^actor, _reason} ->
        {:error, :closed}
    after
      remaining(deadline) ->
        :erlang.unalias(reply)
        abandon(table, token)
        {:error, :timeout}
    end
  end

  defp flush(token) do
    receive do
      {:arbor_rpc_write, ^token, _result} -> flush(token)
    after
      0 -> :ok
    end
  end

  def wake(table, actor) do
    if :atomics.compare_exchange(flags(table), @wake, 0, 1) == :ok,
      do: send(actor, :drain_writes)

    :ok
  end

  # Returns `:more` when it stopped at its count or time bound with work it
  # could still do, so the Actor continues in a later turn instead of leaving
  # the rest to the maintenance tick.
  def drain(table, execute, consume_wake \\ true) do
    _ = if consume_wake, do: :atomics.put(flags(table), @wake, 0)
    deadline = now() + @maintenance_ms

    # Entries are visited in reservation order. Only the ones the drain acts
    # on count towards its bound, so writes still being reserved or published
    # cannot crowd out published ones, and one published during this drain is
    # still executed by it.
    entries =
      table
      |> entries()
      |> Enum.filter(fn {_token, entry} -> :atomics.get(entry.phase, 1) in [-2, -1, 0, 2, 3] end)
      |> Enum.sort_by(fn {_token, entry} -> entry.order end)

    {acted, rest} = drain_entries(entries, table, execute, deadline, 0)

    if acted > 0 and Enum.any?(rest, fn {_token, entry} -> actionable?(entry) end),
      do: :more,
      else: :ok
  end

  defp drain_entries([], _table, _execute, _deadline, acted), do: {acted, []}

  defp drain_entries([{token, entry} | rest] = entries, table, execute, deadline, acted) do
    if acted >= @maintenance_count or expired?(deadline) do
      {acted, entries}
    else
      acted = if drain_entry(table, token, entry, execute), do: acted + 1, else: acted
      drain_entries(rest, table, execute, deadline, acted)
    end
  end

  defp actionable?(entry) do
    case :atomics.get(entry.phase, 1) do
      phase when phase in [0, 2, 3] ->
        true

      phase when phase in [-2, -1] ->
        expired?(entry.deadline) or not Process.alive?(entry.producer)

      _executing_or_uncertain ->
        false
    end
  end

  # True when the entry was executed, released or abandoned.
  defp drain_entry(table, token, entry, execute) do
    cond do
      :atomics.get(entry.phase, 1) in [2, 3] ->
        release(table, token)
        true

      expired?(entry.deadline) or not Process.alive?(entry.producer) ->
        abandon(table, token)
        true

      :atomics.compare_exchange(entry.phase, 1, 0, 1) == :ok ->
        result = execute_claimed(table, token, entry, execute)

        case result do
          {:uncertain, error} ->
            uncertain({table, token}, error)

          {:error, reason} = error
          when reason in [
                 :guardian_timeout,
                 :write_admission_timeout,
                 :cleanup_status_unavailable
               ] ->
            uncertain({table, token}, error)

          result ->
            complete(table, token, result)
        end

        true

      true ->
        false
    end
  end

  defp execute_claimed(
         table,
         token,
         %{phase: phase, producer: producer, deadline: deadline},
         execute
       ) do
    # A drain snapshot can precede publication even though the shared phase
    # becomes claimable. Read the published payload after taking ownership.
    case entry(table, token) do
      {:ok, %{phase: ^phase, producer: ^producer, deadline: ^deadline, data: data}}
      when is_binary(data) ->
        if :atomics.get(phase, 1) == 1 and not expired?(deadline) and Process.alive?(producer),
          do: execute.(data, deadline, {table, token}),
          else: {:error, :timeout}

      _ ->
        {:error, :closed}
    end
  end

  def current?(nil, deadline), do: not expired?(deadline)

  def current?({table, token}, deadline) do
    case entry(table, token) do
      {:ok, entry} ->
        entry.deadline == deadline and not expired?(deadline) and
          :atomics.get(entry.phase, 1) == 1 and Process.alive?(entry.producer)

      _ ->
        false
    end
  catch
    :error, :badarg -> false
  end

  def complete(nil, _result), do: :ok
  def complete({table, token}, result), do: complete(table, token, result)

  def complete(table, token, result) do
    _ =
      with {:ok, entry} <- entry(table, token),
           true <- terminal(entry.phase) do
        _ = notify(entry, token, result)
        release(table, token)
      end

    :ok
  catch
    :error, :badarg -> :ok
  end

  defp notify(entry, token, result) do
    if :atomics.compare_exchange(entry.phase, 2, 0, 1) == :ok,
      do: send(entry.reply, {:arbor_rpc_write, token, result})
  end

  defp terminal(phase) do
    current = :atomics.get(phase, 1)
    current in [1, 4] and :atomics.compare_exchange(phase, 1, current, 2) == :ok
  end

  def uncertain(nil, _result), do: :ok

  def uncertain({table, token}, result) do
    _ =
      with {:ok, entry} <- entry(table, token) do
        _ = :atomics.compare_exchange(entry.phase, 1, 1, 4)
        notify(entry, token, result)
      end

    :ok
  catch
    :error, :badarg -> :ok
  end

  def abandon(table, token) do
    _ =
      with {:ok, entry} <- entry(table, token) do
        current = :atomics.get(entry.phase, 1)
        _ = if current in [-2, -1, 0], do: :atomics.compare_exchange(entry.phase, 1, current, 3)
        release(table, token)
      end

    :ok
  catch
    :error, :badarg -> :ok
  end

  defp release(table, token) do
    with {:ok, entry} <- entry(table, token),
         true <- :atomics.get(entry.phase, 1) in [2, 3] do
      # The row is the credit: removing it returns the credit, once.
      :ets.take(table, token)
    end

    :ok
  end

  def seal(table) do
    :atomics.put(flags(table), @sealed, 1)

    Enum.each(entries(table), fn {token, entry} ->
      current = :atomics.get(entry.phase, 1)

      if current in [-2, -1, 0] and
           :atomics.compare_exchange(entry.phase, 1, current, 3) == :ok do
        notify(entry, token, {:error, :closed})
        release(table, token)
      end
    end)

    :ok
  end

  # A row still being reserved is not yet a pending write.
  def stats(table) do
    entries = for {_token, entry} <- entries(table), do: {:atomics.get(entry.phase, 1), entry}
    pending = for {phase, entry} <- entries, phase != -2, do: entry.bytes

    %{
      pending_writes: length(pending),
      pending_write_bytes: Enum.sum(pending),
      writes_sealed: sealed?(flags(table)),
      uncertain_writes: Enum.count(entries, fn {phase, _entry} -> phase == 4 end)
    }
  end

  @doc false
  def entries(table),
    do: :ets.select(table, [{{:"$1", :_, :"$2"}, [{:is_reference, :"$1"}], [{{:"$1", :"$2"}}]}])

  defp flags(table) do
    [{:limits, _generation, _count, _bytes, _maximum, flags}] = :ets.lookup(table, :limits)
    flags
  end

  defp entry(table, token) do
    case :ets.lookup(table, token) do
      [{^token, _charge, entry}] -> {:ok, entry}
      [] -> :error
    end
  end

  defp sealed?(flags), do: :atomics.get(flags, @sealed) == 1

  defp remaining(:infinity), do: :infinity
  defp remaining(deadline), do: max(0, deadline - now())
  defp expired?(:infinity), do: false
  defp expired?(deadline), do: now() >= deadline
  defp now, do: System.monotonic_time(:millisecond)
end
