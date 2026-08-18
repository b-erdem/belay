# The task reads a real journal out of Postgres, so it only runs on that half
# of the matrix.
if Application.get_env(:belay, :test_storage) == :postgres do
  defmodule Mix.Tasks.Belay.ReplayTest do
    use Belay.Test.Case, async: false

    alias Belay.Test.Budgeted

    setup do
      Mix.shell(Mix.Shell.Process)
      on_exit(fn -> Mix.shell(Mix.Shell.IO) end)

      {:ok, start_belay!()}
    end

    defp url, do: Application.fetch_env!(:belay, :test_pg_url)

    test "replays a completed job and reports the result", %{name: name} do
      {:ok, job} = Belay.insert(name, Budgeted.new(%{"steps" => 2, "usd" => 0.01}))

      assert %{succeeded: 1} = Testing.drain(name, :default)

      Mix.Tasks.Belay.Replay.run([to_string(job.id), "--url", url()])

      assert_received {:mix_shell, :info, [banner]}
      assert banner =~ "replaying job #{job.id}"
      assert banner =~ "over 2 steps"

      assert_received {:mix_shell, :info, [outcome]}
      assert outcome =~ "completed:"
    end

    test "writes a self-contained fixture that is valid Elixir", %{name: name} do
      {:ok, job} = Belay.insert(name, Budgeted.new(%{"steps" => 2, "usd" => 0.01}))

      assert %{succeeded: 1} = Testing.drain(name, :default)

      path =
        Path.join(System.tmp_dir!(), "belay_replay_#{System.unique_integer([:positive])}.exs")

      on_exit(fn -> File.rm(path) end)

      Mix.Tasks.Belay.Replay.run([to_string(job.id), "--url", url(), "--out", path])

      source = File.read!(path)

      # It must parse, name the worker as a module (not the "kind" string),
      # and carry the journal it will replay against.
      assert Code.string_to_quoted!(source)
      assert source =~ "Belay.Replay.from_journal(Belay.Test.Budgeted"
      assert source =~ ~s(name: "s1")
      assert source =~ ~s(name: "s2")
      assert source =~ "Review before"

      assert_received {:mix_shell, :info, [message]}
      assert message =~ "wrote #{path}"
    end

    test "a missing job fails with a clear message" do
      assert_raise Mix.Error, ~r/job 99999999 not found/, fn ->
        Mix.Tasks.Belay.Replay.run(["99999999", "--url", url()])
      end
    end

    test "requires a job id and a url" do
      assert_raise Mix.Error, ~r/usage: mix belay.replay/, fn ->
        Mix.Tasks.Belay.Replay.run(["--url", url()])
      end

      assert_raise Mix.Error, ~r/--url is required/, fn ->
        Mix.Tasks.Belay.Replay.run(["1"])
      end
    end
  end
end
