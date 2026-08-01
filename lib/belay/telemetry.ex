defmodule Belay.Telemetry do
  @moduledoc """
  Telemetry events emitted by Belay:

    * `[:belay, :job, :start]` — measurements: `%{system_time}`;
      metadata: `%{job, name}`
    * `[:belay, :job, :stop]` — measurements: `%{duration}` (native units);
      metadata: `%{job, name, state}`
    * `[:belay, :job, :exception]` — metadata:
      `%{job, name, kind, reason, stacktrace}`
    * `[:belay, :queue, :claim, :start]` — measurements: `%{system_time}`;
      metadata: `%{queue, demand}`
    * `[:belay, :queue, :claim, :stop]` — measurements: `%{duration}`;
      metadata: `%{queue, demand, claimed}`
    * `[:belay, :queue, :claim, :exception]` — metadata:
      `%{queue, demand, kind, reason, stacktrace}`
    * `[:belay, :queue, :scale]` — measurements: `%{limit}` (the new local
      limit); metadata: `%{name, queue, from}` (`from` is the previous limit)

  Attach the bundled logger for structured one-line logs:

      Belay.Telemetry.attach_default_logger(:info)
  """

  require Logger

  @events [
    [:belay, :job, :stop],
    [:belay, :job, :exception]
  ]

  @doc "Attach a one-line logger for job completions and crashes."
  @spec attach_default_logger(Logger.level()) :: :ok | {:error, :already_exists}
  def attach_default_logger(level \\ :info) do
    :telemetry.attach_many("belay-default-logger", @events, &__MODULE__.handle_event/4, %{
      level: level
    })
  end

  @doc "Detach the bundled logger."
  @spec detach_default_logger() :: :ok
  def detach_default_logger do
    :telemetry.detach("belay-default-logger")
  end

  @doc false
  def handle_event([:belay, :job, :stop], measurements, meta, %{level: level}) do
    duration_ms =
      System.convert_time_unit(measurements[:duration] || 0, :native, :millisecond)

    Logger.log(
      level,
      "belay job=#{meta.job.id} worker=#{meta.job.kind} queue=#{meta.job.queue} " <>
        "state=#{meta.state} attempt=#{meta.job.attempt} duration=#{duration_ms}ms"
    )
  end

  def handle_event([:belay, :job, :exception], _measurements, meta, _config) do
    Logger.error(
      "belay job=#{meta.job.id} worker=#{meta.job.kind} crashed: " <>
        Exception.format_banner(meta.kind, meta.reason, meta[:stacktrace] || [])
    )
  end
end
