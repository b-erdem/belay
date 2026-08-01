defmodule Belay.Dashboard do
  @moduledoc """
  An embedded web dashboard with **zero dependencies** — no Phoenix, no Plug,
  no JS build. One child spec:

      children = [
        {Belay, name: MyApp.Belay, ...},
        {Belay.Dashboard, belay: MyApp.Belay, port: 4004}
      ]

  Then open http://localhost:4004 — live queue tiles, a filterable job list,
  a job drawer with the full journal (steps with costs, events, errors,
  children), a rendered **workflow DAG**, and operator actions: retry,
  cancel, signal, and steer.

  Options:

    * `:belay` (required) — the instance name
    * `:port` — default 4004 (`0` picks an ephemeral port; see `port/1`)
    * `:bind` — default `{127, 0, 0, 1}`; bind `{0, 0, 0, 0}` only behind a
      proxy you trust
    * `:token` — when set, every request must carry it
      (`Authorization: Bearer <token>`; `?token=` is accepted only for GET
      requests so browser `EventSource` can authenticate)
    * `:authorizer` — gates the mutating endpoints exactly like the MCP
      server's authorizer: `authorize(tool, args) -> :ok | {:error, msg}`
    * `:allowed_hosts` — the `Host` values this dashboard will answer to.
      Defaults to the loopback names when bound to loopback (the default),
      and to `:any` otherwise, since a proxied deployment is addressed by the
      proxy's name. Set it explicitly (`["belay.internal"]`) when you bind
      beyond loopback; `:any` disables the check.

  Mutations are disabled by default. Configure either `:token` or
  `:authorizer` to enable them. Mutating requests must use JSON and, when an
  `Origin` header is present, it must match the request's `Host` header.

  > #### Host checking {: .info}
  >
  > Comparing `Origin` to `Host` cannot tell a genuine localhost request from
  > a DNS-rebinding one, because an attacker-controlled name pointed at
  > 127.0.0.1 satisfies both sides. `:allowed_hosts` is what actually pins the
  > dashboard to the names you expect.

  The server speaks plain HTTP/1.1 over `gen_tcp` with Erlang's built-in
  request parsing; live updates stream over SSE. It is an operator tool:
  no TLS (front it with your proxy for remote access) and one connection
  per request.
  """

  use GenServer

  require Logger

  alias Belay.{Config, View}

  @max_body_bytes 1_048_576
  @max_header_bytes 65_536
  @max_headers 100
  @default_list_limit 50
  @max_list_limit 500

  # -- Lifecycle ----------------------------------------------------------------

  @doc false
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc false
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.get(opts, :port, 4004)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @doc "The port the dashboard is listening on (useful with `port: 0`)."
  @spec port(GenServer.server()) :: :inet.port_number()
  def port(pid), do: GenServer.call(pid, :port)

  @impl GenServer
  def init(opts) do
    belay = Keyword.fetch!(opts, :belay)
    port = Keyword.get(opts, :port, 4004)
    bind = Keyword.get(opts, :bind, {127, 0, 0, 1})

    {:ok, listen} =
      :gen_tcp.listen(port, [
        :binary,
        packet: :http_bin,
        active: false,
        reuseaddr: true,
        backlog: 64,
        ip: bind
      ])

    {:ok, actual_port} = :inet.port(listen)

    state = %{
      listen: listen,
      port: actual_port,
      belay: belay,
      token: Keyword.get(opts, :token),
      authorizer: Keyword.get(opts, :authorizer),
      allowed_hosts: normalize_allowed_hosts(Keyword.get(opts, :allowed_hosts), bind)
    }

    server = self()

    acceptor = spawn_link(fn -> accept_loop(listen, server, state) end)

    Logger.info("[belay] dashboard for #{inspect(belay)} on http://localhost:#{actual_port}")

    {:ok, Map.put(state, :acceptor, acceptor)}
  end

  @impl GenServer
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  @loopback_hosts ~w(localhost 127.0.0.1 [::1] ::1)

  # Comparing Origin against the request's own Host proves only that the two
  # agree — it never establishes *which* host was asked for. An attacker who
  # points a name they control at 127.0.0.1 (DNS rebinding) satisfies that
  # check, and the browser then treats the response as same-origin and hands
  # the body to their script: every job input, result, and step value.
  #
  # A loopback-bound dashboard can only legitimately be addressed as
  # localhost, so pinning the allowlist there closes the attack and changes
  # nothing for anyone. Any other bind is the documented "behind a proxy you
  # trust" deployment, where Host is the proxy's own name — those stay open
  # unless the operator names their hosts explicitly.
  defp normalize_allowed_hosts(:any, _bind), do: :any

  defp normalize_allowed_hosts(nil, bind)
       when bind in [{127, 0, 0, 1}, {0, 0, 0, 0, 0, 0, 0, 1}] do
    @loopback_hosts
  end

  defp normalize_allowed_hosts(nil, :loopback), do: @loopback_hosts
  defp normalize_allowed_hosts(nil, _bind), do: :any

  defp normalize_allowed_hosts(hosts, _bind) when is_list(hosts) do
    Enum.map(hosts, &String.downcase/1)
  end

  defp allowed_host?(%{allowed_hosts: :any}, _headers), do: true

  defp allowed_host?(%{allowed_hosts: allowed}, headers) do
    case Map.get(headers, "host") do
      nil -> false
      host -> String.downcase(strip_port(host)) in allowed
    end
  end

  defp strip_port("[" <> rest) do
    case String.split(rest, "]", parts: 2) do
      [host, _port] -> "[" <> host <> "]"
      _ -> "[" <> rest
    end
  end

  defp strip_port(host) do
    host |> String.split(":", parts: 2) |> hd()
  end

  defp accept_loop(listen, server, state) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        {:ok, pid} = Task.start(fn -> serve(socket, state) end)

        :gen_tcp.controlling_process(socket, pid)
        send(pid, :go)

        accept_loop(listen, server, state)

      {:error, :closed} ->
        :ok
    end
  end

  # -- Request handling ---------------------------------------------------------

  defp serve(socket, state) do
    receive do
      :go -> :ok
    after
      5_000 -> exit(:normal)
    end

    with {:ok, {:http_request, method, {:abs_path, path}, _version}} <-
           :gen_tcp.recv(socket, 0, 10_000),
         {:ok, headers} <- read_headers(socket, %{}, 0, 0) do
      {route, query} = split_path(to_string(path))

      case read_body(socket, headers) do
        {:ok, body} ->
          respond(socket, state, method, route, query, headers, body)

        {:error, :too_large} ->
          send_json(socket, 413, %{"error" => "request body too large"})

        {:error, :bad_length} ->
          send_json(socket, 400, %{"error" => "invalid content-length"})

        {:error, :incomplete} ->
          send_json(socket, 400, %{"error" => "incomplete request body"})

        {:error, :unsupported_transfer} ->
          send_json(socket, 400, %{"error" => "transfer-encoding is not supported"})
      end
    else
      {:error, :headers_too_large} ->
        send_json(socket, 431, %{"error" => "request headers too large"})

      {:error, :duplicate_content_length} ->
        send_json(socket, 400, %{"error" => "duplicate content-length"})

      _ ->
        :ok
    end
  after
    :gen_tcp.close(socket)
  end

  defp read_headers(_socket, _acc, count, _bytes) when count >= @max_headers,
    do: {:error, :headers_too_large}

  defp read_headers(_socket, _acc, _count, bytes) when bytes >= @max_header_bytes,
    do: {:error, :headers_too_large}

  defp read_headers(socket, acc, count, bytes) do
    case :gen_tcp.recv(socket, 0, 5_000) do
      {:ok, {:http_header, _, name, _, value}} ->
        name = String.downcase(to_string(name))
        value = to_string(value)

        cond do
          name == "content-length" and Map.has_key?(acc, name) ->
            {:error, :duplicate_content_length}

          bytes + byte_size(name) + byte_size(value) > @max_header_bytes ->
            {:error, :headers_too_large}

          true ->
            read_headers(
              socket,
              Map.put(acc, name, value),
              count + 1,
              bytes + byte_size(name) + byte_size(value)
            )
        end

      {:ok, :http_eoh} ->
        {:ok, acc}

      _ ->
        :error
    end
  end

  defp read_body(_socket, %{"transfer-encoding" => _}), do: {:error, :unsupported_transfer}

  defp read_body(socket, headers) do
    case Integer.parse(Map.get(headers, "content-length", "0")) do
      {length, ""} when length > @max_body_bytes ->
        {:error, :too_large}

      {length, ""} when length > 0 ->
        :inet.setopts(socket, packet: :raw)

        case :gen_tcp.recv(socket, length, 5_000) do
          {:ok, body} -> {:ok, body}
          _ -> {:error, :incomplete}
        end

      {0, ""} ->
        {:ok, ""}

      _ ->
        {:error, :bad_length}
    end
  end

  defp split_path(path) do
    case String.split(path, "?", parts: 2) do
      [route] -> {route, %{}}
      [route, query] -> {route, URI.decode_query(query)}
    end
  end

  defp respond(socket, state, method, route, query, headers, body) do
    cond do
      not allowed_host?(state, headers) ->
        send_json(socket, 403, %{
          "error" => "host not allowed",
          "detail" =>
            "this dashboard only answers to #{Enum.join(state.allowed_hosts, ", ")}; " <>
              "set :allowed_hosts to serve another Host header"
        })

      not authorized_request?(state, method, query, headers) ->
        send_json(socket, 401, %{"error" => "unauthorized"})

      method == :POST and not json_request?(headers) ->
        send_json(socket, 415, %{"error" => "content-type must be application/json"})

      method == :POST and not same_origin?(headers) ->
        send_json(socket, 403, %{"error" => "cross-origin mutation denied"})

      method == :POST and not json_object?(body) ->
        send_json(socket, 400, %{"error" => "request body must be a JSON object"})

      method == :GET and route == "/api/sse" ->
        sse_loop(socket, state)

      true ->
        {status, payload} = handle(method, route, query, body, state)

        case payload do
          {:html, html} -> send_response(socket, status, "text/html; charset=utf-8", html)
          json -> send_json(socket, status, json)
        end
    end
  rescue
    error ->
      # The message stays in the log, where the operator can read it, and out
      # of the response, where a Postgrex error would spell out SQL state,
      # table and column names, and a decode error a fragment of stored data.
      ref = 4 |> :crypto.strong_rand_bytes() |> Base.encode16(case: :lower)

      Logger.warning("[belay] dashboard request failed (ref #{ref}): #{Exception.message(error)}")

      send_json(socket, 500, %{"error" => "internal error", "ref" => ref})
  end

  defp authorized_request?(%{token: nil}, _method, _query, _headers), do: true

  defp authorized_request?(%{token: token}, method, query, headers) do
    presented = strip_bearer(Map.get(headers, "authorization")) || get_query_token(method, query)
    is_binary(presented) and secure_equal?(presented, token)
  end

  defp get_query_token(:GET, query), do: query["token"]
  defp get_query_token(_method, _query), do: nil

  defp strip_bearer("Bearer " <> rest), do: rest
  defp strip_bearer(_), do: nil

  # Hashing hides token length; hash_equals/2 compares the fixed-size digests
  # in constant time.
  defp secure_equal?(a, b) when is_binary(a) and is_binary(b) do
    :crypto.hash_equals(:crypto.hash(:sha256, a), :crypto.hash(:sha256, b))
  end

  defp secure_equal?(_a, _b), do: false

  defp json_request?(headers) do
    headers
    |> Map.get("content-type", "")
    |> String.downcase()
    |> String.split(";", parts: 2)
    |> hd()
    |> String.trim()
    |> Kernel.==("application/json")
  end

  defp json_object?(body) do
    case Jason.decode(body) do
      {:ok, value} when is_map(value) -> true
      _ -> false
    end
  end

  defp same_origin?(headers) do
    case Map.get(headers, "origin") do
      nil -> true
      "null" -> false
      origin -> same_authority?(URI.parse(origin), Map.get(headers, "host"))
    end
  end

  defp same_authority?(%URI{scheme: scheme, host: host, port: port}, request_host)
       when scheme in ["http", "https"] and is_binary(host) and is_binary(request_host) do
    origin_port = port || if(scheme == "https", do: 443, else: 80)
    request = URI.parse("#{scheme}://#{request_host}")
    request_port = request.port || if(scheme == "https", do: 443, else: 80)

    String.downcase(host) == String.downcase(request.host || "") and origin_port == request_port
  end

  defp same_authority?(_origin, _request_host), do: false

  # -- Routes -------------------------------------------------------------------

  defp handle(:GET, "/", _query, _body, _state) do
    {200, {:html, Belay.Dashboard.Page.html()}}
  end

  defp handle(:GET, "/api/overview", _query, _body, state) do
    jobs = Belay.list_jobs(state.belay, limit: 30)
    {storage, ref} = Belay.Config.fetch!(state.belay).storage_ref
    {:ok, rows} = storage.queue_stats(ref)

    stats =
      Enum.reduce(rows, %{}, fn %{queue: q, state: s, count: c}, acc ->
        Map.update(acc, q, %{s => c}, &Map.put(&1, s, c))
      end)

    spend = %{
      "usd_micros" => rows |> Enum.map(& &1.usd_micros) |> Enum.sum(),
      "tokens" => rows |> Enum.map(& &1.tokens) |> Enum.sum()
    }

    {200,
     %{
       "instance" => inspect(state.belay),
       "stats" => stats,
       "spend" => spend,
       "queues" => queue_specs(state),
       "recent" => Enum.map(jobs, &View.job_summary/1)
     }}
  end

  defp handle(:GET, "/api/jobs", query, _body, state) do
    case list_filters(query) do
      {:ok, filters} ->
        {200,
         %{"jobs" => state.belay |> Belay.list_jobs(filters) |> Enum.map(&View.job_summary/1)}}

      {:error, message} ->
        {400, %{"error" => message}}
    end
  end

  defp handle(:GET, "/api/jobs/" <> id, query, body, state) do
    with_job_id(id, fn id -> job_detail(id, query, body, state) end)
  end

  defp handle(:GET, "/api/workflows/" <> workflow_id, _query, _body, state) do
    jobs = Belay.Workflow.jobs(state.belay, workflow_id)

    {200,
     %{
       "workflow_id" => workflow_id,
       "jobs" => Enum.map(jobs, &View.job_summary/1),
       "done" => jobs != [] and Enum.all?(jobs, &Belay.Job.terminal?/1)
     }}
  end

  defp handle(:POST, "/api/jobs/" <> rest, _query, body, state) do
    case String.split(rest, "/", parts: 2) do
      [id, action] when action in ["retry", "cancel", "steer"] ->
        with_job_id(id, &mutate(state, action, &1, decode_body(body)))

      _ ->
        {404, %{"error" => "unknown action"}}
    end
  end

  defp handle(:POST, "/api/signals", _query, body, state) do
    case decode_body(body) do
      %{"scope" => scope, "name" => name} = params when is_binary(scope) and is_binary(name) ->
        with :ok <- authorize_mutation(state, "signal", params) do
          :ok = Belay.signal(state.belay, scope, name, Map.get(params, "payload", %{}))

          {200, %{"delivered" => true}}
        end

      _ ->
        {400, %{"error" => "scope and name are required strings"}}
    end
  end

  defp handle(_method, _route, _query, _body, _state) do
    {404, %{"error" => "not found"}}
  end

  defp job_detail(id, _query, _body, state) do
    case Belay.get_job(state.belay, id) do
      {:ok, job} ->
        {:ok, steps} = Belay.steps(state.belay, id)
        events = Belay.events(state.belay, id)
        children = Belay.list_jobs(state.belay, parent_id: id)

        {200,
         job
         |> View.job_detail()
         |> Map.put("steps", Enum.map(steps, &View.step_summary/1))
         |> Map.put("events", Enum.map(events, &View.event_summary/1))
         |> Map.put("children", Enum.map(children, &View.job_summary/1))}

      {:error, :not_found} ->
        {404, %{"error" => "job #{id} not found"}}
    end
  end

  # Bad parameters are refused, not repaired. An out-of-range limit used to be
  # unbounded; quietly clamping it instead would hand a caller fewer rows than
  # it asked for with no indication, which is a data-loss bug in whatever is
  # reading this endpoint.
  defp list_filters(query) do
    query
    |> Map.take(["queue", "state", "workflow_id", "limit", "before_id", "parent_id"])
    |> Enum.reduce_while({:ok, %{limit: @default_list_limit}}, fn {key, value}, {:ok, acc} ->
      case filter_value(key, value) do
        {:ok, parsed} -> {:cont, {:ok, Map.put(acc, String.to_existing_atom(key), parsed)}}
        {:error, message} -> {:halt, {:error, message}}
      end
    end)
  end

  defp filter_value("limit", value) do
    case Integer.parse(value) do
      {number, ""} when number >= 1 and number <= @max_list_limit -> {:ok, number}
      {_number, ""} -> {:error, "limit must be between 1 and #{@max_list_limit}"}
      _ -> {:error, "limit must be an integer"}
    end
  end

  defp filter_value(key, value) when key in ["before_id", "parent_id"] do
    case Integer.parse(value) do
      {number, ""} -> {:ok, number}
      _ -> {:error, "#{key} must be an integer"}
    end
  end

  defp filter_value(_key, value), do: {:ok, value}

  # Path ids come straight off the wire: a non-numeric one is a client error,
  # not an internal one.
  defp with_job_id(raw, fun) do
    case Integer.parse(raw) do
      {id, ""} -> fun.(id)
      _ -> {400, %{"error" => "invalid job id"}}
    end
  end

  defp mutate(state, "retry", id, params) do
    with :ok <- authorize_mutation(state, "retry_job", Map.put(params, "id", id)) do
      case Belay.retry_job(state.belay, id) do
        {:ok, job} -> {200, View.job_summary(job)}
        {:error, reason} -> {409, %{"error" => to_string(reason)}}
      end
    end
  end

  defp mutate(state, "cancel", id, params) do
    with :ok <- authorize_mutation(state, "cancel_job", Map.put(params, "id", id)) do
      {:ok, status} = Belay.cancel_job(state.belay, id)

      {200, %{"cancel" => to_string(status)}}
    end
  end

  defp mutate(state, "steer", id, params) do
    with :ok <- authorize_mutation(state, "steer_job", Map.put(params, "id", id)) do
      :ok = Belay.steer_job(state.belay, id, Map.get(params, "payload", %{}))

      {200, %{"steered" => id}}
    end
  end

  defp authorize_mutation(%{authorizer: nil, token: nil}, _tool, _args) do
    {403, %{"error" => "dashboard mutations are disabled; configure :token or :authorizer"}}
  end

  defp authorize_mutation(%{authorizer: nil, token: token}, _tool, _args) when is_binary(token),
    do: :ok

  defp authorize_mutation(%{authorizer: authorizer}, tool, args) do
    case run_authorizer(authorizer, tool, args) do
      :ok -> :ok
      {:error, message} -> {403, %{"error" => "unauthorized: #{message}"}}
      other -> {403, %{"error" => "unauthorized: #{inspect(other)}"}}
    end
  end

  defp run_authorizer(fun, tool, args) when is_function(fun, 2), do: fun.(tool, args)
  defp run_authorizer(module, tool, args) when is_atom(module), do: module.authorize(tool, args)

  defp decode_body(""), do: %{}

  defp decode_body(body) do
    case Jason.decode(body) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp queue_specs(state) do
    config = Config.fetch!(state.belay)

    static = Map.new(config.queues, fn {queue, spec} -> {queue, spec_view(spec)} end)

    dynamic =
      try do
        Map.new(Belay.Queues.dynamic_specs(config), fn {queue, spec} ->
          {queue, spec |> spec_view() |> Map.put("dynamic", true)}
        end)
      rescue
        _ -> %{}
      end

    Map.merge(static, dynamic)
  end

  defp spec_view(spec) do
    %{
      "limit" => spec.local_limit,
      "limit_min" => spec.limit_min,
      "global_limit" => spec.global_limit,
      "rate" => spec.rate && Map.new(spec.rate, fn {k, v} -> {to_string(k), v} end),
      "partition" => spec.partition && Tuple.to_list(spec.partition) |> Enum.map(&to_string/1),
      "manual" => spec.manual
    }
  end

  # -- SSE ----------------------------------------------------------------------

  defp sse_loop(socket, state) do
    :inet.setopts(socket, packet: :raw)

    :gen_tcp.send(socket, [
      "HTTP/1.1 200 OK\r\n",
      "content-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: keep-alive\r\n\r\n"
    ])

    sse_push(socket, state)
  end

  defp sse_push(socket, state) do
    # The instance can go away mid-stream (shutdown, test teardown); end the
    # stream quietly instead of crashing the connection task.
    {_status, payload} =
      try do
        handle(:GET, "/api/overview", %{}, "", state)
      catch
        _, _ -> {:halt, nil}
      end

    with false <- payload == nil,
         :ok <- :gen_tcp.send(socket, ["data: ", Jason.encode!(payload), "\n\n"]) do
      Process.sleep(1_000)
      sse_push(socket, state)
    else
      _ -> :ok
    end
  end

  # -- Response plumbing --------------------------------------------------------

  defp send_json(socket, status, payload) do
    send_response(socket, status, "application/json", Jason.encode!(payload))
  end

  defp send_response(socket, status, content_type, body) do
    :inet.setopts(socket, packet: :raw)

    :gen_tcp.send(socket, [
      "HTTP/1.1 #{status} #{reason(status)}\r\n",
      "content-type: #{content_type}\r\n",
      "content-length: #{IO.iodata_length(body)}\r\n",
      "connection: close\r\n\r\n",
      body
    ])
  end

  defp reason(200), do: "OK"
  defp reason(400), do: "Bad Request"
  defp reason(401), do: "Unauthorized"
  defp reason(403), do: "Forbidden"
  defp reason(404), do: "Not Found"
  defp reason(409), do: "Conflict"
  defp reason(413), do: "Content Too Large"
  defp reason(415), do: "Unsupported Media Type"
  defp reason(431), do: "Request Header Fields Too Large"
  defp reason(_), do: "Error"
end
