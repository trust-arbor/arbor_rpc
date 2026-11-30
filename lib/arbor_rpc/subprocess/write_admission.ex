defmodule Arbor.RPC.Subprocess.WriteAdmission do
  @moduledoc false

  # Each write is one ETS row, `{token, entry}`. Its phase is an atomics cell
  # that fences payload publication, physical submission and abandonment:
  # -1: reserved, 0: published, 1: executing, 2: conclusive, 3: abandoned,
  # 4: uncertain physical outcome. Only 2/3 can release retained credit, and
  # `:ets.take/2` makes that release happen once.
  #
  # The budget is a second atomics array, so producers reserve and release
  # credit without copying or contending on a shared row: 1: pending count,
  # 2: pending bytes, 3: sealed, 4: a drain wake is queued. A reservation adds
  # its charge and takes it back when that passes a limit, so two producers
  # racing for the last credit can both be refused.
  @maintenance_count 32
  @maintenance_ms 5
  @count 1
  @bytes 2
  @sealed 3
  @wake 4

  def new(generation, limits) do
    table = :ets.new(__MODULE__, [:set, :public, read_concurrency: true, write_concurrency: true])

    :ets.insert(
      table,
      {:limits, generation, limits.max_pending_writes, limits.max_pending_write_bytes,
       limits.max_write_bytes, :atomics.new(4, signed: true)}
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
    {:limits, _generation, count_limit, byte_limit, _maximum, budget} = limits
    phase = :atomics.new(2, signed: true)
    :atomics.put(phase, 1, -1)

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

    cond do
      expired?(deadline) ->
        {:error, :timeout}

      sealed?(budget) ->
        {:error, :closed}

      not charge(budget, count_limit, byte_limit, charge) ->
        {:error, :backpressure}

      true ->
        :ets.insert(table, {token, entry})

        # A seal that missed this row leaves it to its producer.
        if sealed?(budget) do
          abandon(table, token)
          {:error, :closed}
        else
          {:ok, entry}
        end
    end
  end

  defp charge(budget, count_limit, byte_limit, charge) do
    cond do
      :atomics.add_get(budget, @count, 1) > count_limit ->
        :atomics.sub(budget, @count, 1)
        false

      :atomics.add_get(budget, @bytes, charge) > byte_limit ->
        :atomics.sub(budget, @bytes, charge)
        :atomics.sub(budget, @count, 1)
        false

      true ->
        true
    end
  end

  defp publish(table, actor, token, entry, data, deadline) do
    binary = IO.iodata_to_binary(data)

    binary =
      if :binary.referenced_byte_size(binary) > byte_size(binary),
        do: :binary.copy(binary),
        else: binary

    budget = budget(table)

    result =
      cond do
        sealed?(budget) -> {:error, :closed}
        expired?(deadline) -> {:error, :timeout}
        :atomics.get(entry.phase, 1) != -1 -> {:error, :timeout}
        # False when the row was already released.
        :ets.update_element(table, token, {2, %{entry | data: binary}}) -> :ok
        true -> {:error, :timeout}
      end

    cond do
      result != :ok ->
        abandon(table, token)
        result

      not expired?(deadline) and :atomics.compare_exchange(entry.phase, 1, -1, 0) == :ok ->
        wake(table, actor)
        :ok

      true ->
        abandon(table, token)
        if sealed?(budget), do: {:error, :closed}, else: {:error, :timeout}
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
    if :atomics.compare_exchange(budget(table), @wake, 0, 1) == :ok,
      do: send(actor, :drain_writes)

    :ok
  end

  # Returns `:more` when it stopped at its count or time bound with work it
  # could still do, so the Actor continues in a later turn instead of leaving
  # the rest to the maintenance tick.
  def drain(table, execute, consume_wake \\ true) do
    _ = if consume_wake, do: :atomics.put(budget(table), @wake, 0)
    deadline = now() + @maintenance_ms

    {batch, rest} =
      entries(table)
      |> Enum.filter(fn {_token, entry} -> :atomics.get(entry.phase, 1) in [-1, 0, 2, 3] end)
      |> Enum.sort_by(fn {_token, entry} -> entry.order end)
      |> Enum.split(@maintenance_count)

    {progress, halted} =
      Enum.reduce_while(batch, {false, false}, fn {token, entry}, {progress, _halted} ->
        if expired?(deadline),
          do: {:halt, {progress, true}},
          else: {:cont, {drain_entry(table, token, entry, execute) or progress, false}}
      end)

    if progress and (halted or rest != []), do: :more, else: :ok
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
        _ = if current in [-1, 0], do: :atomics.compare_exchange(entry.phase, 1, current, 3)
        release(table, token)
      end

    :ok
  catch
    :error, :badarg -> :ok
  end

  defp release(table, token) do
    with {:ok, entry} <- entry(table, token),
         true <- :atomics.get(entry.phase, 1) in [2, 3],
         # Only one caller takes the row, so its credit is returned once.
         [{^token, entry}] <- :ets.take(table, token) do
      budget = budget(table)
      :atomics.sub(budget, @bytes, entry.bytes)
      :atomics.sub(budget, @count, 1)
    end

    :ok
  end

  def seal(table) do
    :atomics.put(budget(table), @sealed, 1)

    Enum.each(entries(table), fn {token, entry} ->
      current = :atomics.get(entry.phase, 1)

      if current in [-1, 0] and :atomics.compare_exchange(entry.phase, 1, current, 3) == :ok do
        notify(entry, token, {:error, :closed})
        release(table, token)
      end
    end)

    :ok
  end

  def stats(table) do
    budget = budget(table)

    %{
      pending_writes: :atomics.get(budget, @count),
      pending_write_bytes: :atomics.get(budget, @bytes),
      writes_sealed: sealed?(budget),
      uncertain_writes:
        Enum.count(entries(table), fn {_token, entry} -> :atomics.get(entry.phase, 1) == 4 end)
    }
  end

  @doc false
  def budget(table) do
    [{:limits, _generation, _count, _bytes, _maximum, budget}] = :ets.lookup(table, :limits)
    budget
  end

  @doc false
  def entries(table),
    do: :ets.select(table, [{{:"$1", :"$2"}, [{:is_reference, :"$1"}], [{{:"$1", :"$2"}}]}])

  defp entry(table, token) do
    case :ets.lookup(table, token) do
      [{^token, entry}] -> {:ok, entry}
      [] -> :error
    end
  end

  defp sealed?(budget), do: :atomics.get(budget, @sealed) == 1

  defp remaining(:infinity), do: :infinity
  defp remaining(deadline), do: max(0, deadline - now())
  defp expired?(:infinity), do: false
  defp expired?(deadline), do: now() >= deadline
  defp now, do: System.monotonic_time(:millisecond)
end
