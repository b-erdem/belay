if Application.get_env(:belay, :test_storage) == :postgres do
  defmodule Belay.PostgresSchemaTest do
    use ExUnit.Case, async: false

    alias Belay.Storage.Postgres

    setup do
      url = Application.fetch_env!(:belay, :test_pg_url)
      opts = url |> Postgres.parse_url() |> Keyword.put(:pool_size, 1)
      {:ok, conn} = Postgrex.start_link(opts)

      %{conn: conn, url: url}
    end

    test "migration records the stable contract major separately from its revision", %{
      conn: conn
    } do
      # The revision moves with every additive migration; the contract major
      # only moves when the wire/schema contract itself breaks. Revision 4
      # added belay_steps.parent, which is additive and nullable, so old nodes
      # keep working against a migrated database.
      assert %{rows: [[4, 1]]} =
               Postgrex.query!(
                 conn,
                 "SELECT max(version), max(contract_major) FROM belay_meta",
                 []
               )
    end

    test "storage startup rejects a newer contract major", %{conn: conn, url: url} do
      Postgrex.query!(conn, "UPDATE belay_meta SET contract_major = 2", [])

      try do
        config = %Belay.Config{
          name: Module.concat(__MODULE__, "I#{System.unique_integer([:positive])}")
        }

        assert {:error, %RuntimeError{message: message}} =
                 Postgres.start_link({config, url: url, pool_size: 1})

        assert message =~ "incompatible Belay schema"
        assert message =~ "contract major 1"
      after
        Postgrex.query!(conn, "UPDATE belay_meta SET contract_major = 1", [])
      end
    end
  end
end
