defmodule Belay.Workflow do
  @moduledoc """
  Jobs composed with directed acyclic dependencies.

      alias Belay.Workflow

      {:ok, jobs} =
        Workflow.new()
        |> Workflow.add(:fetch, MyApp.Fetch.new(%{"id" => 1}))
        |> Workflow.add(:parse, MyApp.Parse.new(%{}), deps: [:fetch])
        |> Workflow.add(:store, MyApp.Store.new(%{}), deps: [:parse])
        |> Workflow.insert(MyBelay)

  Dependent jobs are inserted `held` and released transactionally as their
  upstreams succeed. When an upstream fails or is cancelled, dependents cancel
  by default; `ignore: [:failed]` / `ignore: [:cancelled]` (per job or
  workflow-wide) treats that outcome as satisfied instead.
  """

  alias Belay.Config

  defstruct id: nil, entries: [], names: MapSet.new(), ignore: []

  @type t :: %__MODULE__{
          id: String.t(),
          entries: [map()],
          names: MapSet.t(String.t()),
          ignore: [String.t()]
        }
  @type status :: %{
          total: non_neg_integer(),
          state_counts: %{optional(String.t()) => non_neg_integer()},
          done?: boolean()
        }

  @doc "Create a workflow. Options: `:workflow_id`, `:ignore` ([:failed | :cancelled])."
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    %__MODULE__{
      id: Keyword.get(opts, :workflow_id, random_id()),
      ignore: opts |> Keyword.get(:ignore, []) |> Enum.map(&to_string/1)
    }
  end

  @doc "Add a named job. `deps` must reference previously added names."
  @spec add(t(), String.t() | atom(), Belay.buildable(), keyword()) :: t()
  def add(%__MODULE__{} = workflow, name, {Belay.Worker, worker, input, opts}, wf_opts \\ []) do
    name = to_string(name)
    deps = wf_opts |> Keyword.get(:deps, []) |> Enum.map(&to_string/1)

    if MapSet.member?(workflow.names, name) do
      raise ArgumentError, "workflow already contains a job named #{inspect(name)}"
    end

    case Enum.reject(deps, &MapSet.member?(workflow.names, &1)) do
      [] -> :ok
      missing -> raise ArgumentError, "unknown workflow deps: #{inspect(missing)}"
    end

    ignore =
      wf_opts |> Keyword.get(:ignore, workflow.ignore) |> Enum.map(&to_string/1)

    entry = %{name: name, worker: worker, input: input, opts: opts, deps: deps, ignore: ignore}

    %{workflow | entries: [entry | workflow.entries], names: MapSet.put(workflow.names, name)}
  end

  @doc "Insert all workflow jobs atomically. Returns `{:ok, %{name => job}}`."
  @spec insert(t(), Belay.instance()) :: {:ok, %{String.t() => Belay.Job.t()}}
  def insert(%__MODULE__{} = workflow, name) do
    config = Config.fetch!(name)
    {storage, ref} = config.storage_ref
    now = Config.now(config)

    rows =
      workflow.entries
      |> Enum.reverse()
      |> Enum.map(fn entry ->
        opts =
          entry.opts
          |> Keyword.merge(
            now: now,
            workflow_id: workflow.id,
            wf_name: entry.name,
            wf_deps: entry.deps,
            wf_ignore: entry.ignore
          )
          |> Keyword.put(:state, if(entry.deps == [], do: "ready", else: "held"))
          |> Keyword.put(:encryption_key, Config.encryption_key(config))

        Belay.Job.new(entry.worker, entry.input, opts, entry.worker.__belay_defaults__())
      end)

    {:ok, jobs} = storage.insert_jobs(ref, rows, now)

    check_complete!(workflow, jobs)

    jobs |> Enum.map(& &1.queue) |> Enum.uniq() |> Enum.each(&Belay.poke(config, &1))

    {:ok, Map.new(jobs, &{&1.wf_name, &1})}
  end

  # Inserts skip rows whose user-supplied `unique:` key collides with an
  # existing incomplete job. For a lone job that is the point; for a workflow
  # member it is fatal and silent — dependents were inserted `held`, and
  # settlement treats a missing dependency as neither satisfied nor doomed,
  # so they stay held forever while `status/2` never reports done.
  defp check_complete!(workflow, jobs) do
    inserted = MapSet.new(jobs, & &1.wf_name)

    case workflow.names |> MapSet.difference(inserted) |> MapSet.to_list() do
      [] ->
        :ok

      missing ->
        raise ArgumentError,
              "workflow #{workflow.id} could not insert #{inspect(Enum.sort(missing))}: " <>
                "a unique: key collided with an existing incomplete job. Dependents would " <>
                "wait on them forever, so nothing was started."
    end
  end

  @doc "All jobs in a workflow."
  @spec jobs(Belay.instance(), String.t()) :: [Belay.Job.t()]
  def jobs(name, workflow_id) do
    config = Config.fetch!(name)
    {storage, ref} = config.storage_ref

    {:ok, jobs} = storage.workflow_jobs(ref, workflow_id)

    jobs
  end

  @doc "Status summary: `%{total:, state_counts:, done?:}`."
  @spec status(Belay.instance(), String.t()) :: status()
  def status(name, workflow_id) do
    jobs = jobs(name, workflow_id)
    counts = Enum.frequencies_by(jobs, & &1.state)

    %{
      total: length(jobs),
      state_counts: counts,
      done?: jobs != [] and Enum.all?(jobs, &Belay.Job.terminal?/1)
    }
  end

  defp random_id do
    :crypto.strong_rand_bytes(16) |> Base.encode16(case: :lower)
  end
end
