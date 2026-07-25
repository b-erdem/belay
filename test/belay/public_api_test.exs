defmodule Belay.PublicAPITest do
  use ExUnit.Case, async: true

  test "every documented public function has documentation and a spec" do
    failures =
      :belay
      |> Application.spec(:modules)
      |> Enum.flat_map(&module_failures/1)

    assert failures == []
  end

  defp module_failures(module) do
    case Code.fetch_docs(module) do
      {:docs_v1, _, _, _, :hidden, _, _} ->
        []

      {:docs_v1, _, _, _, _module_doc, _, docs} ->
        specs =
          case Code.Typespec.fetch_specs(module) do
            {:ok, specs} -> MapSet.new(specs, &elem(&1, 0))
            :error -> MapSet.new()
          end

        for {{kind, name, arity}, _, _, doc, _} <- docs,
            kind in [:function, :macro],
            doc != :hidden,
            doc == :none or not MapSet.member?(specs, {name, arity}) do
          {module, name, arity, if(doc == :none, do: :missing_documentation, else: :missing_spec)}
        end

      _ ->
        []
    end
  end
end
