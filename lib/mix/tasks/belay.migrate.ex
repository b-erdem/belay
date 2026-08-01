defmodule Mix.Tasks.Belay.Migrate do
  @shortdoc "Create or update the Belay schema"

  @moduledoc """
  Create or update Belay's tables (idempotent):

      mix belay.migrate --url postgres://localhost/my_app

  The URL may also come from the `DATABASE_URL` or `BELAY_URL` environment
  variables. Pass `--create` to create the database first if it does not
  exist yet.

  Migrations take a transaction-scoped advisory lock, so several nodes may
  run this concurrently during a deploy. This is the same work
  `Belay.Storage.Postgres.migrate!/1` does — use whichever fits your release
  process.
  """

  use Mix.Task

  @switches [url: :string, create: :boolean]

  @impl Mix.Task
  def run(argv) do
    {opts, _argv, _invalid} = OptionParser.parse(argv, strict: @switches)

    url =
      opts[:url] || System.get_env("DATABASE_URL") || System.get_env("BELAY_URL") ||
        Mix.raise("pass --url postgres://... or set DATABASE_URL")

    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:postgrex)

    if opts[:create] do
      :ok = Belay.Storage.Postgres.ensure_database!(url)
    end

    :ok = Belay.Storage.Postgres.migrate!(url)

    Mix.shell().info("Belay schema is up to date.")
  end
end
