defmodule Arbor.RPC.Subprocess.Actor do
  @moduledoc false
  use GenServer
  alias Arbor.RPC.Framing
  alias Arbor.RPC.Subprocess.{Command, Guardian, WriteAdmission}

  @defaults [
    max_frame_bytes: 1_048_576,
    max_queue_bytes: 4_194_304,
    max_queue_frames: 1024,
    max_waiters: 128,
    max_input_chunk_bytes: 4_194_304,
    max_mailbox_messages: 1024,
    max_write_bytes: 1_048_576,
    max_pending_writes: 64,
    max_pending_write_bytes: 4_194_304,
    cleanup_timeout: 500,
    eof_grace: 250,
    term_grace: 100,
    closed_retention: 5000,
    receipt_retention: 5000,
    startup_timeout: 1000
  ]

  @impl true
  def init({owner, generation, command, opts}) do
    Process.flag(:trap_exit, true)
    # A facade can validate this specific actor without asking its mailbox,
    # including when a close request times out while the actor is suspended.
    Process.put({__MODULE__, :generation}, generation)
    Process.put({__MODULE__, :owner}, owner)
    owner_monitor = Process.monitor(owner)

    with {:ok, limits} <- limits(opts),
         :ok <- boolean_options(opts),
         {:ok, command} <- Command.resolve(command, opts),
         {:ok, guardian} <- Guardian.start(owner, self(), generation, command, opts, limits),
         {:ok, proof} <- Guardian.proof(guardian, generation) do
      Process.put({__MODULE__, :guardian}, guardian)
      writes = WriteAdmission.new(generation, limits)
      Process.put({__MODULE__, :writes}, writes)
      Process.send_after(self(), :maintain_writes, 25)

      {:ok,
       %{
         writes: writes,
         owner: owner,
         owner_monitor: owner_monitor,
         generation: generation,
         proof: proof,
         guardian: guardian,
         guardian_monitor: Process.monitor(guardian),
         limits: limits,
         decoder: Framing.new(max_frame_bytes: limits.max_frame_bytes),
         queue: :queue.new(),
         count: 0,
         bytes: 0,
         inflight: %{},
         waiters: :queue.new(),
         waiter_count: 0,
         consumer: nil,
         consumer_monitor: nil,
         window: 0,
         closed: nil,
         closed_timer: nil,
         held: nil,
         exited: false,
         terminal_sent: false,
         cleanup_result: :ok
       }}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp limits(opts) do
    invalid =
      Enum.find(@defaults, fn {key, default} ->
        value = Keyword.get(opts, key, default)
        not valid_limit?(key, value)
      end)

    if invalid do
      {:error, {:invalid_limit, elem(invalid, 0)}}
    else
      limits = Map.new(@defaults, fn {key, default} -> {key, Keyword.get(opts, key, default)} end)
      limits = fit_eof_grace(limits, Keyword.has_key?(opts, :eof_grace))

      if limits.cleanup_timeout >= limits.eof_grace + limits.term_grace + 50,
        do: {:ok, limits},
        else: {:error, :invalid_cleanup_budget}
    end
  end

  # An implicit EOF grace shrinks to fit budgets chosen before it existed.
  defp fit_eof_grace(limits, true), do: limits

  defp fit_eof_grace(limits, false) do
    room = max(0, limits.cleanup_timeout - limits.term_grace - 50)
    %{limits | eof_grace: min(limits.eof_grace, room)}
  end

  defp valid_limit?(:eof_grace, value), do: is_integer(value) and value in 0..60_000

  defp valid_limit?(key, value)
       when key in [
              :startup_timeout,
              :cleanup_timeout,
              :term_grace,
              :closed_retention,
              :receipt_retention
            ],
       do: is_integer(value) and value in 1..60_000

  defp valid_limit?(:max_write_bytes, value), do: is_integer(value) and value in 1..67_108_864
  defp valid_limit?(_key, value), do: is_integer(value) and value > 0

  defp boolean_options(opts) do
    case Enum.find(
           [:process_group, :stderr_to_stdout],
           &(not is_boolean(Keyword.get(opts, &1, false)))
         ) do
      nil -> :ok
      key -> {:error, {:invalid_option, key}}
    end
  end

  @impl true
  def handle_call(_request, {caller, _tag}, state) when node(caller) != node(),
    do: {:reply, {:error, :remote_caller_not_supported}, state}

  def handle_call({generation, _request}, _from, %{generation: current} = state)
      when generation != current do
    {:reply, {:error, :stale_generation}, state}
  end

  def handle_call({_generation, :stats}, _from, state) do
    {:reply,
     Map.merge(WriteAdmission.stats(state.writes), %{
       frames: state.count,
       bytes: state.bytes,
       queued: :queue.len(state.queue),
       inflight: map_size(state.inflight),
       waiters: state.waiter_count,
       closed: state.closed != nil
     }), state}
  end

  def handle_call({_generation, :connected?}, _from, state),
    do: {:reply, state.closed == nil, state}

  def handle_call({_generation, :os_pid}, _from, state),
    do: {:reply, state.proof.pid, state}

  def handle_call({_generation, :close}, _from, state) do
    state = state |> close(:closed) |> terminal_now()
    state = reply_all_waiters(state, {:closed, state.closed, Framing.remainder(state.decoder)})
    {:stop, :normal, state.cleanup_result, state}
  end

  def handle_call({_generation, :close_input}, _from, %{closed: closed} = state)
      when closed != nil,
      do: {:reply, {:error, :closed}, state}

  def handle_call({_generation, :close_input}, _from, state) do
    # Published writes drain first, within one drain budget. Sealing only after
    # the Guardian accepts keeps writes open if it refuses (e.g. backpressure);
    # the Guardian itself rejects any write after a successful close_input.
    drain_writes(state)
    result = Guardian.close_input(state.guardian, state.generation, 1100)
    if result == :ok, do: WriteAdmission.seal(state.writes)

    state =
      if result == {:error, :helper_closed},
        do: close(state, :helper_closed, :failure),
        else: state

    reply(result, state)
  end

  def handle_call({_generation, {:write, _data}}, _from, %{closed: closed} = state)
      when closed != nil do
    {:reply, {:error, :closed}, state}
  end

  def handle_call({_generation, {:write, data}}, _from, state) do
    result =
      with :ok <- validate_write(data, state.limits.max_write_bytes) do
        Guardian.write(state.guardian, state.generation, data, 1100)
      end

    state =
      if result == {:error, :helper_closed},
        do: close(state, :helper_closed, :failure),
        else: state

    reply(result, state)
  end

  def handle_call(
        {_generation, {:next, _deadline, _acceptance_deadline, _immediate}},
        _from,
        %{consumer: consumer} = state
      )
      when consumer != nil do
    {:reply, {:error, :subscribed}, state}
  end

  def handle_call({_generation, {:next, deadline, acceptance_deadline, immediate}}, from, state) do
    cond do
      reader_expired?(deadline, acceptance_deadline, immediate) ->
        {:reply, {:error, :timeout}, state}

      state.closed != nil and :queue.is_empty(state.queue) ->
        result = {:closed, state.closed, Framing.remainder(state.decoder)}
        {:stop, :normal, result, reply_all_waiters(%{state | terminal_sent: true}, result)}

      immediate and not buffered_before?(state.queue, deadline) ->
        {:reply, {:error, :timeout}, state}

      not :queue.is_empty(state.queue) ->
        {{:value, {frame, _received_at}}, queue} = :queue.out(state.queue)

        # Answered before held output is taken up: that can close the child,
        # which waits on cleanup, and a reader with a short timeout would lose
        # the frame already taken from the queue.
        GenServer.reply(from, {:ok, frame})

        noreply(
          drained(%{
            state
            | queue: queue,
              count: state.count - 1,
              bytes: state.bytes - byte_size(frame)
          })
        )

      state.waiter_count >= state.limits.max_waiters ->
        {:reply, {:error, :waiter_limit}, state}

      true ->
        token = make_ref()
        monitor = Process.monitor(elem(from, 0))

        timer =
          if deadline == :infinity,
            do: nil,
            else: Process.send_after(self(), {:waiter_timeout, token}, max(0, deadline - now()))

        waiter = %{from: from, token: token, monitor: monitor, deadline: deadline, timer: timer}

        state = %{
          state
          | waiters: :queue.in(waiter, state.waiters),
            waiter_count: state.waiter_count + 1
        }

        noreply(state)
    end
  end

  def handle_call({_generation, {:subscribe, consumer, window}}, _from, state) do
    cond do
      not is_pid(consumer) or node(consumer) != node() or not Process.alive?(consumer) ->
        {:reply, {:error, :invalid_consumer}, state}

      not is_integer(window) or window <= 0 or window > state.limits.max_queue_frames ->
        {:reply, {:error, :invalid_window}, state}

      state.consumer != nil ->
        {:reply, {:error, :already_subscribed}, state}

      state.waiter_count > 0 ->
        {:reply, {:error, :readers_waiting}, state}

      true ->
        state = %{
          state
          | consumer: consumer,
            consumer_monitor: Process.monitor(consumer),
            window: window
        }

        reply(:ok, state)
    end
  end

  def handle_call({_generation, {:ack, token}}, {caller, _tag}, state) do
    cond do
      caller != state.consumer ->
        {:reply, {:error, :not_consumer}, state}

      not Map.has_key?(state.inflight, token) ->
        {:reply, {:error, :invalid_ack}, state}

      true ->
        {bytes, inflight} = Map.pop(state.inflight, token)
        state = %{state | inflight: inflight, count: state.count - 1, bytes: state.bytes - bytes}
        reply(:ok, drained(state))
    end
  end

  @impl true
  def handle_info(:drain_writes, state) do
    continue_drain(drain_writes(state))
    noreply(state)
  end

  def handle_info(:maintain_writes, state) do
    continue_drain(drain_writes(state, false))
    Process.send_after(self(), :maintain_writes, 25)
    noreply(state)
  end

  def handle_info(
        {:arbor_rpc_native, guardian, generation, {:chunk, sequence, data}},
        %{guardian: guardian, generation: generation, closed: nil} = state
      ) do
    {:message_queue_len, mailbox} = Process.info(self(), :message_queue_len)

    cond do
      mailbox > state.limits.max_mailbox_messages ->
        noreply(close(state, :mailbox_pressure, :failure))

      byte_size(data) > state.limits.max_input_chunk_bytes ->
        noreply(close(state, :input_chunk_too_large, :failure))

      true ->
        noreply(admit(state, sequence, data))
    end
  end

  # The child has exited, so only what its pipe already holds is still to
  # come. `settle/1` takes up anything held under the wider post-exit limits.
  def handle_info(
        {:arbor_rpc_native, guardian, generation, :vendor_exited},
        %{guardian: guardian, generation: generation} = state
      ),
      do: noreply(%{state | exited: true})

  def handle_info(
        {:arbor_rpc_native, guardian, generation, {:closed, reason}},
        %{guardian: guardian, generation: generation} = state
      ),
      do: noreply(close(state, reason, :natural))

  def handle_info({:DOWN, monitor, :process, _pid, reason}, %{guardian_monitor: monitor} = state),
    do: noreply(close(state, {:guardian_down, reason}))

  def handle_info({:waiter_timeout, token}, state) do
    noreply(remove_waiters(state, &(&1.token == token), {:error, :timeout}))
  end

  def handle_info({:closed_timeout, ref}, %{closed_timer: {ref, _timer}} = state) do
    reason = if state.count > 0, do: {:drain_timeout, state.closed}, else: state.closed
    state = %{state | closed: reason} |> terminal_now()
    result = {:closed, reason, Framing.remainder(state.decoder)}
    {:stop, :normal, reply_all_waiters(state, result)}
  end

  # A closed-retention limit that a later frame taken has since replaced.
  def handle_info({:closed_timeout, _ref}, state), do: {:noreply, state}

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{owner_monitor: monitor} = state) do
    state = state |> close(:owner_down) |> terminal_now()

    {:stop, :normal,
     reply_all_waiters(state, {:closed, state.closed, Framing.remainder(state.decoder)})}
  end

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{consumer_monitor: monitor} = state) do
    state = close(state, :consumer_down)
    {:stop, :normal, state}
  end

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, state),
    do: noreply(remove_waiters(state, &(&1.monitor == monitor), nil))

  def handle_info(_message, state), do: {:noreply, state}

  defp reader_expired?(deadline, acceptance_deadline, immediate) do
    (acceptance_deadline != :infinity and now() >= acceptance_deadline) or
      (deadline != :infinity and not immediate and now() >= deadline)
  end

  defp drain_writes(state, consume_wake \\ true) do
    WriteAdmission.drain(
      state.writes,
      fn data, deadline, context ->
        if state.closed do
          {:error, :closed}
        else
          Guardian.write_admitted(state.guardian, state.generation, data, deadline, context)
        end
      end,
      consume_wake
    )
  end

  # A drain is bounded so output keeps flowing; the rest of a backlog is taken
  # up after the messages already waiting.
  defp continue_drain(:more), do: send(self(), :drain_writes)
  defp continue_drain(_done), do: :ok

  defp validate_write(data, limit) do
    if :erlang.iolist_size(data) <= limit, do: :ok, else: {:error, :write_too_large}
  catch
    :error, :badarg -> {:error, :invalid_iodata}
  end

  # Frames a chunk's bytes into the queue. When the queue is full the rest of
  # the chunk is held and its native credit is not returned, so the helper stops
  # reading the child and the child waits on its pipe. `resume/1` takes the
  # held bytes up again as readers make room. Held bytes are at most one chunk.
  defp admit(state, sequence, data) do
    carried = byte_size(Framing.remainder(state.decoder))

    case Framing.reduce(state.decoder, data, {state, 0}, &enqueue/2) do
      {:ok, {state, _framed}, decoder} ->
        Guardian.ack(state.guardian, state.generation, sequence)
        %{state | decoder: decoder, held: nil}

      {:error, :queue_full, {state, framed}, decoder} ->
        # The first frame taken included the bytes carried from earlier chunks.
        used = max(framed - carried, 0)
        rest = binary_part(data, used, byte_size(data) - used)
        %{state | decoder: decoder, held: {sequence, rest}}

      {:error, reason, {state, _framed}, decoder} ->
        close(%{state | decoder: decoder}, reason, :failure)
    end
  end

  defp enqueue(frame, {state, framed}) do
    bytes = byte_size(frame)

    {frame_limit, byte_limit} = queue_limits(state)

    cond do
      # A frame the configured queue could never hold is a configuration
      # error, not pressure, whether or not the child has exited.
      bytes > state.limits.max_queue_bytes ->
        {:error, :queue_byte_limit}

      state.count + 1 > frame_limit ->
        {:error, :queue_full}

      state.bytes + bytes > byte_limit ->
        {:error, :queue_full}

      true ->
        {:ok,
         {%{
            state
            | queue: :queue.in({frame, now()}, state.queue),
              count: state.count + 1,
              bytes: state.bytes + bytes
          }, framed + bytes + 1}}
    end
  end

  # Holding output back only works while the child can wait on its pipe. Once
  # it has exited, the helper keeps the pipe for `closed_retention` and no
  # longer, so its remaining output is taken in without waiting for readers.
  # That output is what the pipe holds plus the chunk in flight. The frame
  # allowance covers the default 64 KiB pipe and a 16 KiB chunk even when
  # every byte is an empty line; a larger pipe of very short lines can exceed
  # it. Past the allowance the queue holds back again, so memory stays bounded.
  @exit_allowance_frames 131_072
  @exit_allowance_bytes 1_048_576

  defp queue_limits(%{exited: true, limits: limits}),
    do:
      {limits.max_queue_frames + @exit_allowance_frames,
       limits.max_queue_bytes + @exit_allowance_bytes}

  defp queue_limits(%{limits: limits}), do: {limits.max_queue_frames, limits.max_queue_bytes}

  # Delivers what is queued, then frames held bytes into the room that made,
  # until nothing more moves.
  defp settle(state) do
    state = deliver(state)

    case state do
      %{held: {sequence, data}, closed: nil, terminal_sent: false} ->
        resumed = admit(state, sequence, data)

        if resumed.held == state.held, do: resumed, else: settle(resumed)

      _ ->
        state
    end
  end

  defp deliver(%{terminal_sent: true} = state), do: state

  defp deliver(%{consumer: consumer} = state) when consumer != nil do
    if map_size(state.inflight) < state.window and not :queue.is_empty(state.queue) do
      {{:value, {frame, _received_at}}, queue} = :queue.out(state.queue)
      token = make_ref()
      send(consumer, {:arbor_rpc, state.generation, {:frame, token, frame}})
      deliver(%{state | queue: queue, inflight: Map.put(state.inflight, token, byte_size(frame))})
    else
      if state.closed != nil and state.count == 0 and not state.terminal_sent do
        send(
          consumer,
          {:arbor_rpc, state.generation,
           {:closed, state.closed, Framing.remainder(state.decoder)}}
        )

        %{state | terminal_sent: true}
      else
        state
      end
    end
  end

  defp deliver(state) do
    case :queue.out(state.waiters) do
      {:empty, _queue} ->
        state

      {{:value, waiter}, waiters} ->
        if expired?(waiter) or not Process.alive?(elem(waiter.from, 0)) do
          release(waiter, {:error, :timeout})
          deliver(%{state | waiters: waiters, waiter_count: state.waiter_count - 1})
        else
          deliver_waiter(state, waiter, waiters)
        end
    end
  end

  defp deliver_waiter(state, waiter, waiters) do
    case :queue.out(state.queue) do
      {{:value, {frame, _received_at}}, queue} ->
        release(waiter, {:ok, frame})

        deliver(
          drained(%{
            state
            | queue: queue,
              count: state.count - 1,
              bytes: state.bytes - byte_size(frame),
              waiters: waiters,
              waiter_count: state.waiter_count - 1
          })
        )

      {:empty, _queue} when state.closed != nil ->
        result = {:closed, state.closed, Framing.remainder(state.decoder)}
        release(waiter, result)

        reply_all_waiters(
          %{state | waiters: waiters, waiter_count: state.waiter_count - 1, terminal_sent: true},
          result
        )

      {:empty, _queue} ->
        state
    end
  end

  # Timeout zero still allows an already-buffered frame to be drained. Other
  # finite waiters expire before they can consume frames arriving past deadline.
  defp expired?(%{deadline: :infinity}), do: false
  defp expired?(%{deadline: deadline}), do: now() >= deadline

  defp buffered_before?(queue, deadline) do
    case :queue.peek(queue) do
      {:value, {_frame, received_at}} -> received_at <= deadline
      :empty -> false
    end
  end

  defp reply(result, state) do
    state = settle(state)
    if state.terminal_sent, do: {:stop, :normal, result, state}, else: {:reply, result, state}
  end

  defp noreply(state) do
    state = settle(state)
    if state.terminal_sent, do: {:stop, :normal, state}, else: {:noreply, state}
  end

  defp remove_waiters(state, predicate, reply) do
    {remove, retain} = state.waiters |> :queue.to_list() |> Enum.split_with(predicate)
    Enum.each(remove, &release(&1, reply))
    %{state | waiters: :queue.from_list(retain), waiter_count: length(retain)}
  end

  defp reply_all_waiters(state, reply), do: remove_waiters(state, fn _ -> true end, reply)

  defp release(waiter, reply) do
    if waiter.timer, do: Process.cancel_timer(waiter.timer)
    Process.demonitor(waiter.monitor, [:flush])
    if reply, do: GenServer.reply(waiter.from, reply)
  end

  defp close(state, reason, kind \\ :requested)
  defp close(%{closed: closed} = state, _reason, _kind) when closed != nil, do: state

  defp close(state, reason, kind) do
    WriteAdmission.seal(state.writes)
    # A failed stream is not an orderly shutdown: report it without the EOF grace.
    mode = if kind == :failure, do: :prompt, else: :graceful
    timeout = state.limits.cleanup_timeout + 200
    result = Guardian.close(state.guardian, state.generation, timeout, mode)
    reason = if result == :ok, do: reason, else: {:cleanup_failed, reason, result}
    # A closed stream takes no more input; bytes still held are not delivered.
    arm_closed(%{state | closed: reason, cleanup_result: result, held: nil})
  end

  # Frames admitted before the close are kept until the reader has been idle
  # for `closed_retention`; each frame it takes restarts that limit.
  defp arm_closed(state) do
    ref = make_ref()
    timer = Process.send_after(self(), {:closed_timeout, ref}, state.limits.closed_retention)
    %{state | closed_timer: {ref, timer}}
  end

  defp drained(%{closed_timer: {_ref, timer}} = state) do
    Process.cancel_timer(timer)
    arm_closed(state)
  end

  defp drained(state), do: state

  defp terminal_now(%{consumer: consumer, terminal_sent: false} = state)
       when consumer != nil do
    send(
      consumer,
      {:arbor_rpc, state.generation, {:closed, state.closed, Framing.remainder(state.decoder)}}
    )

    %{state | terminal_sent: true}
  end

  defp terminal_now(state), do: state

  @impl true
  def terminate(_reason, state) do
    close(state, :actor_stopped)
    :ok
  end

  defp now, do: System.monotonic_time(:millisecond)
end
