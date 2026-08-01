defmodule Belay.MCP do
  @moduledoc """
  A Model Context Protocol server over stdio, so AI assistants (Claude Code,
  Cursor, or your own agents) can inspect and operate a Belay installation:

      # .mcp.json / MCP client config
      {"command": "mix", "args": ["belay.mcp", "--url", "postgres://.../my_app"]}

  Read tools: `stats`, `list_jobs`, `get_job` (with steps, events, children),
  `workflow_status`. Write tools (clearly named as mutations): `retry_job`,
  `cancel_job`, `signal`, `steer_job`. Mutations are disabled by default;
  configure an `:authorizer` or explicitly set `allow_mutations: true`.

  The server talks JSON-RPC 2.0 over newline-delimited stdio and needs only
  database access — no running Belay instance required.
  """

  alias Belay.Job

  @protocol_version "2025-06-18"

  # One definition drives both `tools/list` and argument validation, so the
  # schema a client is handed is exactly the schema it is held to.
  @tool_specs [
    %{
      name: "stats",
      description: "Per-queue, per-state job counts across the installation.",
      properties: %{},
      required: []
    },
    %{
      name: "list_jobs",
      description: "List jobs newest-first. All filters optional.",
      properties: %{
        "queue" => %{"type" => "string"},
        "state" => %{
          "type" => "string",
          "enum" => ~w(ready running awaiting held paused succeeded failed cancelled)
        },
        "workflow_id" => %{"type" => "string"},
        "limit" => %{"type" => "integer", "default" => 20}
      },
      required: []
    },
    %{
      name: "get_job",
      description:
        "Full detail for one job: fields, errors, recorded steps with costs, emitted events, and children.",
      properties: %{"id" => %{"type" => "integer"}},
      required: ["id"]
    },
    %{
      name: "workflow_status",
      description: "State counts and completion for a workflow or batch.",
      properties: %{"workflow_id" => %{"type" => "string"}},
      required: ["workflow_id"]
    },
    %{
      name: "retry_job",
      description: "MUTATES: resurrect a failed or cancelled job for another run.",
      properties: %{"id" => %{"type" => "integer"}},
      required: ["id"]
    },
    %{
      name: "cancel_job",
      description: "MUTATES: cancel a job (immediate when parked, cooperative when running).",
      properties: %{"id" => %{"type" => "integer"}},
      required: ["id"]
    },
    %{
      name: "signal",
      description: "MUTATES: deliver a durable signal to a scope (e.g. approve an awaiting job).",
      properties: %{
        "scope" => %{"type" => "string", "description" => "e.g. job:123 or wf:<id>"},
        "name" => %{"type" => "string"},
        "payload" => %{"type" => "object", "default" => %{}}
      },
      required: ["scope", "name"]
    },
    %{
      name: "steer_job",
      description:
        "MUTATES: inject steering guidance a running job reads at its next step boundary.",
      properties: %{
        "id" => %{"type" => "integer"},
        "payload" => %{"type" => "object"}
      },
      required: ["id", "payload"]
    }
  ]

  # -- Serving ------------------------------------------------------------------

  @doc """
  Blocking stdio serve loop. `storage` is a `{module, ref}` pair.

  Options:

    * `:authorizer` — a module exporting `authorize(tool_name, args)` (or a
      2-arity fun) returning `:ok` or `{:error, message}`, consulted before
      every **mutating** tool call (`retry_job`, `cancel_job`, `signal`,
      `steer_job`). Introspection tools are never gated. This is the hook for
      capability systems such as [Legant](https://github.com/legant-dev/legant):
      verify the caller's grant offline and deny anything the token doesn't
      attenuate to.
    * `:allow_mutations` — explicitly enable every mutation without an
      authorizer (default `false`); intended only for a trusted local client.
  """
  @spec serve({module(), term()}, keyword()) :: :ok
  def serve(storage, opts \\ []) do
    case IO.read(:stdio, :line) do
      :eof ->
        :ok

      {:error, _reason} ->
        :ok

      line ->
        line
        |> String.trim()
        |> handle_line(storage, opts)

        serve(storage, opts)
    end
  end

  defp handle_line("", _storage, _opts), do: :ok

  defp handle_line(line, storage, opts) do
    case Jason.decode(line) do
      {:ok, request} ->
        case handle_request(request, storage, opts) do
          nil -> :ok
          response -> IO.write([Jason.encode!(response), "\n"])
        end

      {:error, _} ->
        IO.write([Jason.encode!(error_response(nil, -32700, "parse error")), "\n"])
    end
  end

  # -- Request handling (pure; unit-testable) -----------------------------------

  @doc false
  def handle_request(request, storage, opts \\ [])

  def handle_request(%{"method" => "initialize", "id" => id}, _storage, _opts) do
    result(id, %{
      "protocolVersion" => @protocol_version,
      "capabilities" => %{"tools" => %{}},
      "serverInfo" => %{"name" => "belay", "version" => version()}
    })
  end

  def handle_request(%{"method" => "notifications/" <> _}, _storage, _opts), do: nil

  def handle_request(%{"method" => "ping", "id" => id}, _storage, _opts), do: result(id, %{})

  def handle_request(%{"method" => "tools/list", "id" => id}, _storage, _opts) do
    result(id, %{"tools" => tools()})
  end

  def handle_request(
        %{"method" => "tools/call", "id" => id, "params" => %{"name" => tool} = params},
        storage,
        opts
      ) do
    args = Map.get(params, "arguments", %{})

    case call_and_encode(tool, args, storage, opts) do
      {:ok, text} ->
        result(id, %{"content" => [%{"type" => "text", "text" => text}]})

      {:error, message} ->
        result(id, %{
          "content" => [%{"type" => "text", "text" => message}],
          "isError" => true
        })
    end
  end

  def handle_request(%{"id" => id}, _storage, _opts) do
    error_response(id, -32601, "method not found")
  end

  def handle_request(_request, _storage, _opts), do: nil

  # A tool call must always answer on the JSON-RPC channel. Every stage here
  # can raise on hostile or merely sloppy input — a caller-supplied authorizer,
  # an argument of the wrong type reaching a bound query parameter, a stored
  # value that will not re-encode — and an escaping raise unwinds the serve
  # loop and takes the client's whole session down with it.
  defp call_and_encode(tool, args, storage, opts) do
    with :ok <-
           authorize(
             Keyword.get(opts, :authorizer),
             Keyword.get(opts, :allow_mutations, false),
             tool,
             args
           ),
         :ok <- validate_args(tool, args),
         {:ok, data} <- call_tool(tool, args, storage) do
      {:ok, Jason.encode!(data, pretty: true)}
    end
  rescue
    error -> {:error, "#{tool} failed: #{Exception.message(error)}"}
  catch
    :exit, reason -> {:error, "#{tool} failed: #{inspect(reason)}"}
    :throw, value -> {:error, "#{tool} failed: #{inspect(value)}"}
  end

  # The advertised inputSchema, actually enforced. Without this a client that
  # sends `"id": "42"` (or 42.0 — LLM clients do both) binds a non-integer to
  # a bigint query parameter and the encode error kills the transport.
  defp validate_args(tool, args) when is_map(args) do
    case Enum.find(@tool_specs, &(&1.name == tool)) do
      nil -> {:error, "unknown tool: #{tool}"}
      spec -> with :ok <- check_required(spec, args), do: check_types(spec, args)
    end
  end

  defp validate_args(_tool, _args), do: {:error, "arguments must be an object"}

  defp check_required(spec, args) do
    case Enum.reject(spec.required, &Map.has_key?(args, &1)) do
      [] -> :ok
      missing -> {:error, "missing required argument(s): #{Enum.join(missing, ", ")}"}
    end
  end

  defp check_types(spec, args) do
    Enum.reduce_while(spec.properties, :ok, fn {key, property}, :ok ->
      case Map.fetch(args, key) do
        :error -> {:cont, :ok}
        {:ok, value} -> {:cont, :ok} |> check_property(key, property, value)
      end
    end)
  end

  defp check_property(cont, key, %{"type" => type} = property, value) do
    enum = Map.get(property, "enum")

    cond do
      not type_ok?(type, value) ->
        {:halt,
         {:error, "argument #{key} must be #{article(type)} #{type}, got: #{inspect(value)}"}}

      is_list(enum) and value not in enum ->
        {:halt, {:error, "argument #{key} must be one of: #{Enum.join(enum, ", ")}"}}

      true ->
        cont
    end
  end

  defp type_ok?("string", value), do: is_binary(value)
  defp type_ok?("integer", value), do: is_integer(value)
  defp type_ok?("object", value), do: is_map(value)

  defp article("integer"), do: "an"
  defp article(_type), do: "a"

  @mutating_tools ~w(retry_job cancel_job signal steer_job)

  defp authorize(_authorizer, _allow_mutations, tool, _args) when tool not in @mutating_tools,
    do: :ok

  defp authorize(nil, true, _tool, _args), do: :ok

  defp authorize(nil, false, _tool, _args) do
    {:error, "mutations are disabled; configure an authorizer or pass allow_mutations: true"}
  end

  defp authorize(authorizer, _allow_mutations, tool, args) do
    case run_authorizer(authorizer, tool, args) do
      :ok -> :ok
      {:error, message} -> {:error, "unauthorized: #{message}"}
      other -> {:error, "unauthorized: #{inspect(other)}"}
    end
  end

  defp run_authorizer(fun, tool, args) when is_function(fun, 2), do: fun.(tool, args)
  defp run_authorizer(module, tool, args) when is_atom(module), do: module.authorize(tool, args)

  # -- Tools --------------------------------------------------------------------

  defp tools do
    for spec <- @tool_specs do
      %{
        "name" => spec.name,
        "description" => spec.description,
        "inputSchema" => %{
          "type" => "object",
          "properties" => spec.properties,
          "required" => spec.required
        }
      }
    end
  end

  defp call_tool("stats", _args, {mod, ref}) do
    {:ok, rows} = mod.queue_stats(ref)

    {:ok, rows}
  end

  defp call_tool("list_jobs", args, {mod, ref}) do
    filters =
      args
      |> Map.take(["queue", "state", "workflow_id", "limit"])
      |> Map.new(fn {k, v} -> {String.to_existing_atom(k), v} end)
      |> Map.put_new(:limit, 20)
      |> Map.update!(:limit, &clamp_limit/1)

    {:ok, jobs} = mod.list_jobs(ref, filters)

    {:ok, Enum.map(jobs, &job_summary/1)}
  end

  defp call_tool("get_job", %{"id" => id}, {mod, ref}) do
    with {:ok, job} <- fetch_job(mod, ref, id) do
      {:ok, steps} = mod.list_steps(ref, id)
      {:ok, events} = mod.list_events(ref, id, 0)
      {:ok, children} = mod.children(ref, id)

      {:ok,
       job
       |> job_detail()
       |> Map.put("steps", Enum.map(steps, &step_summary/1))
       |> Map.put("events", Enum.map(events, &event_summary/1))
       |> Map.put("children", Enum.map(children, &job_summary/1))}
    end
  end

  defp call_tool("workflow_status", %{"workflow_id" => workflow_id}, {mod, ref}) do
    {:ok, jobs} = mod.workflow_jobs(ref, workflow_id)

    counts = Enum.frequencies_by(jobs, & &1.state)

    {:ok,
     %{
       "workflow_id" => workflow_id,
       "total" => length(jobs),
       "state_counts" => counts,
       "done" => jobs != [] and Enum.all?(jobs, &Job.terminal?/1),
       "jobs" => Enum.map(jobs, &job_summary/1)
     }}
  end

  defp call_tool("retry_job", %{"id" => id}, {mod, ref}) do
    case mod.retry(ref, id, DateTime.utc_now()) do
      {:ok, job} -> {:ok, job_summary(job)}
      {:error, reason} -> {:error, "cannot retry job #{id}: #{reason}"}
    end
  end

  defp call_tool("cancel_job", %{"id" => id}, {mod, ref}) do
    {:ok, %{status: status}} = mod.request_cancel(ref, id, DateTime.utc_now())

    {:ok, %{"id" => id, "cancel" => to_string(status)}}
  end

  defp call_tool("signal", %{"scope" => scope, "name" => name} = args, {mod, ref}) do
    payload = Map.get(args, "payload", %{})

    {:ok, woken} = mod.put_signal(ref, scope, name, payload, DateTime.utc_now())

    {:ok, %{"delivered" => true, "woke_jobs" => Enum.map(woken, & &1.id)}}
  end

  defp call_tool("steer_job", %{"id" => id, "payload" => payload}, {mod, ref}) do
    {:ok, _woken} = mod.put_signal(ref, "job:#{id}", "$steer", payload, DateTime.utc_now())

    {:ok, %{"steered" => id}}
  end

  defp call_tool(name, _args, _storage), do: {:error, "unknown tool: #{name}"}

  # A negative limit is a SQL error and an unbounded one materializes the
  # whole table into one response.
  @max_limit 500

  defp clamp_limit(limit) when is_integer(limit), do: limit |> max(1) |> min(@max_limit)
  defp clamp_limit(_limit), do: 20

  # -- Serialization ------------------------------------------------------------

  defp fetch_job(mod, ref, id) do
    case mod.get_job(ref, id) do
      {:ok, job} -> {:ok, job}
      :error -> {:error, "job #{id} not found"}
    end
  end

  @doc false
  defdelegate job_summary(job), to: Belay.View
  @doc false
  defdelegate job_detail(job), to: Belay.View
  @doc false
  defdelegate step_summary(step), to: Belay.View
  @doc false
  defdelegate event_summary(event), to: Belay.View

  defp result(id, payload), do: %{"jsonrpc" => "2.0", "id" => id, "result" => payload}

  defp error_response(id, code, message) do
    %{"jsonrpc" => "2.0", "id" => id, "error" => %{"code" => code, "message" => message}}
  end

  defp version, do: Application.spec(:belay, :vsn) |> to_string()
end

defmodule Mix.Tasks.Belay.Mcp do
  @shortdoc "Serve the Belay MCP server over stdio"

  @moduledoc """
  Serve the Belay MCP server over stdio against a Postgres database:

      mix belay.mcp --url postgres://user:pass@host:5432/my_app

  The URL may also come from the `BELAY_URL` environment variable. Add it to
  an MCP client config to let AI assistants inspect queues, jobs, steps, and
  events. Mutation tools are read-only by default; pass `--authorizer MyGuard`
  for policy-gated writes or `--allow-mutations` to opt in explicitly.
  """

  use Mix.Task

  @impl Mix.Task
  def run(argv) do
    {opts, _rest} =
      OptionParser.parse!(argv,
        strict: [url: :string, authorizer: :string, allow_mutations: :boolean]
      )

    url =
      opts[:url] || System.get_env("BELAY_URL") ||
        Mix.raise("pass --url postgres://... or set BELAY_URL")

    authorizer =
      case opts[:authorizer] do
        nil -> nil
        name -> name |> String.replace_prefix("Elixir.", "") |> then(&Module.concat([&1]))
      end

    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:postgrex)
    {:ok, _} = Application.ensure_all_started(:jason)

    conn_opts =
      url
      |> Belay.Storage.Postgres.parse_url()
      |> Keyword.merge(
        name: Belay.MCP.Conn,
        pool_size: 2,
        types: Belay.Storage.PostgresTypes
      )

    {:ok, _} = Postgrex.start_link(conn_opts)

    Belay.MCP.serve({Belay.Storage.Postgres, Belay.MCP.Conn},
      authorizer: authorizer,
      allow_mutations: opts[:allow_mutations] || false
    )
  end
end
