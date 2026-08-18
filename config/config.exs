import Config

if config_env() == :test do
  # BELAY_PG=1 runs the shared suite against Postgres instead of Memory.
  config :belay, :test_storage, if(System.get_env("BELAY_PG"), do: :postgres, else: :memory)

  # Defaults to the docker-compose/CI instance; BELAY_PG_URL points the suite
  # at any other Postgres, so contributors are not required to reproduce that
  # exact setup to run the Postgres half of the matrix.
  config :belay,
         :test_pg_url,
         System.get_env("BELAY_PG_URL", "postgres://postgres:belay@localhost:55433/belay_test")

  config :logger, level: :warning
end
