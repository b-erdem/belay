defmodule Mix.Tasks.Belay.Replay do
  @shortdoc "Replay a job against its recorded journal, or write it out as a test"

  @moduledoc """
  Re-run a job's *code* against the *journal it actually committed*, so a
  production failure becomes something you can debug locally — and commit.

      # What did job 4821 do?
      mix belay.replay 4821 --url postgres://localhost/my_app

      # Freeze it as a regression test.
      mix belay.replay 4821 --url postgres://localhost/my_app \\
        --out test/regressions/job_4821_test.exs

  Nothing is executed. Every memoized read — steps, sleeps, spawns — returns
  its recorded value, `emit/2` and `debit/3` are inert, and the database is
  opened read-only. Replaying a live job is safe: no ack, no attempt consumed,
  no lease touched.

  ## What it tells you

    * **completed** — the current code walks the same path the journal
      recorded, and returns this value.
    * **diverged at `<step>`** — the code asked for a step the journal does not
      have. This is the useful one: it names the exact point where today's code
      departs from what production ran. Run it before deploying a worker change
      to find out whether in-flight jobs will survive it.
    * **blocked on `<control>`** — the recording stopped at a signal or sleep
      that never resolved.
    * **raised** — the code itself raised during replay.

  ## Fixtures

  `--out` writes a self-contained ExUnit file: the worker, the input, and the
  steps, with no database dependency and no Belay instance required. It runs
  anywhere `mix test` runs, which is what makes a production incident into a
  permanent regression test.

  > #### Fixtures contain journal values {: .warning}
  >
  > A fixture embeds the step values the job committed, which may include
  > personal data or secrets. It is a copy of production data — review it
  > before committing, and treat it like any other fixture carrying real
  > values. If the instance encrypts at rest, values are embedded as stored
  > (encrypted), and replaying them needs the same key.

  ## Options

    * `--url` — Postgres URL of the database holding the job (required)
    * `--out` — write a fixture here instead of replaying now
    * `--module` — module name for the generated test (inferred from `--out`)
    * `--check-determinism` — replay repeatedly and compare the step sequences
    * `--runs` — how many times, with `--check-determinism` (default 3)

  Run this from your application, so worker modules are loadable.
  """

  use Mix.Task

  alias Belay.Storage.Postgres

  @switches [
    url: :string,
    out: :string,
    module: :string,
    check_determinism: :boolean,
    runs: :integer
  ]

  @impl Mix.Task
  def run(argv) do
    {opts, args, _} = OptionParser.parse(argv, strict: @switches)

    job_id = parse_job_id(args)
    url = opts[:url] || Mix.raise("--url is required (the database holding job #{job_id})")

    Mix.Task.run("app.start")

    {job, steps} = fetch(url, job_id)

    cond do
      opts[:check_determinism] -> check_determinism(job, steps, opts)
      opts[:out] -> write_fixture(opts[:out], opts[:module], job, steps)
      true -> replay_now(job, steps)
    end
  end

  defp parse_job_id([id]) do
    case Integer.parse(id) do
      {int, ""} -> int
      _ -> Mix.raise("expected a job id, got #{inspect(id)}")
    end
  end

  defp parse_job_id(_), do: Mix.raise("usage: mix belay.replay JOB_ID --url URL [--out FILE]")

  # A throwaway connection, closed before anything is replayed: the task reads
  # the journal and then has no further business with the database.
  defp fetch(url, job_id) do
    conn_opts =
      url
      |> Postgres.parse_url()
      |> Keyword.put(:types, Belay.Storage.PostgresTypes)

    {:ok, conn} = Postgrex.start_link(conn_opts)

    try do
      case Postgres.get_job(conn, job_id) do
        {:ok, job} ->
          {:ok, steps} = Postgres.list_steps(conn, job_id)
          {job, steps}

        :error ->
          Mix.raise("job #{job_id} not found")
      end
    after
      GenServer.stop(conn)
    end
  end

  defp replay_now(job, steps) do
    worker = Belay.Job.worker_module!(job)

    Mix.shell().info("replaying job #{job.id} (#{job.kind}) over #{length(steps)} steps\n")

    case Belay.Replay.from_journal(worker, job.input, steps) do
      {:ok, result, _trace} ->
        Mix.shell().info("completed: #{inspect(result, pretty: true)}")

      {:blocked, {:missing_step, name}, trace} ->
        Mix.shell().error("diverged at step #{inspect(name)}")

        Mix.shell().info(
          "\nThe journal has: #{Enum.map_join(trace, ", ", & &1.name)}\n" <>
            "Today's code asked for #{inspect(name)}, which production never ran."
        )

      {:blocked, reason, _trace} ->
        Mix.shell().error("blocked: #{inspect(reason)}")

      {:raised, {kind, reason}, _trace} ->
        Mix.shell().error("raised: #{Exception.format_banner(kind, reason)}")
    end
  end

  defp check_determinism(job, steps, opts) do
    worker = Belay.Job.worker_module!(job)
    runs = opts[:runs] || 3

    Mix.shell().info("replaying job #{job.id} (#{job.kind}) #{runs} times\n")

    case Belay.Replay.check_determinism(worker, job.input, steps, runs: runs) do
      :ok ->
        Mix.shell().info("deterministic: every run asked for the same steps, in the same order")

      {:diverged, first, other} ->
        Mix.shell().error("non-deterministic: runs asked for different steps")

        Mix.shell().info(
          "\n  one run:     #{Enum.join(first, ", ")}" <>
            "\n  another run: #{Enum.join(other, ", ")}\n\n" <>
            "Code between steps took a different path on the same journal. Look for " <>
            ":rand, the wall clock, or ambient state driving a branch."
        )
    end
  end

  defp write_fixture(path, module, job, steps) do
    module = module || infer_module(path)

    File.mkdir_p!(Path.dirname(path))
    File.write!(path, fixture(module, job, steps))

    Mix.shell().info(
      "wrote #{path} (#{length(steps)} steps)\n\nRun it with:\n\n    mix test #{path}"
    )
  end

  defp infer_module(path) do
    path
    |> Path.basename(".exs")
    |> Macro.camelize()
    |> then(&"Belay.Regression.#{&1}")
  end

  defp fixture(module, job, steps) do
    # job.kind is the module name as a string ("MyApp.Worker"); the fixture
    # needs the module itself, which inspect/1 renders back as valid source.
    worker = Belay.Job.worker_module!(job)

    step_terms =
      Enum.map_join(steps, ",\n        ", fn step ->
        "%{name: #{inspect(step.name)}, value: #{inspect(step.value)}, " <>
          "usd_micros: #{step.usd_micros}, tokens: #{step.tokens}}"
      end)

    """
    # Generated by `mix belay.replay #{job.id}`.
    #
    # Replays #{job.kind} against the journal job #{job.id} committed in
    # production. No database and no Belay instance required.
    #
    # NOTE: the step values below are a copy of production data. Review before
    # committing.
    defmodule #{module} do
      use ExUnit.Case, async: true

      @input #{inspect(job.input, limit: :infinity)}

      @steps [
        #{step_terms}
      ]

      test "job #{job.id} replays against its recorded journal" do
        assert {:ok, _result, _trace} =
                 Belay.Replay.from_journal(#{inspect(worker)}, @input, @steps)
      end
    end
    """
  end
end
