defmodule Iceberg.CatalogTest do
  use ExUnit.Case, async: true

  import Iceberg.TestHelpers
  alias Iceberg.{Catalog, Error, Table}

  @moduletag :tmp_dir

  test "tables can be created and loaded", %{tmp_dir: dir} do
    catalog = catalog(dir)

    assert {:ok, %Table{namespace: ["analytics"], name: "events"}} =
             Catalog.create_table(catalog, "analytics", "events", events_schema(),
               properties: %{"write.parquet.compression-codec" => "zstd"}
             )

    assert {:error, %Error{kind: :table_already_exists}} =
             Catalog.create_table(catalog, "analytics", "events", events_schema())

    assert {:ok, table} = Catalog.load_table(catalog, ["analytics"], "events")
    metadata = Table.metadata(table)
    assert metadata["properties"]["write.parquet.compression-codec"] == "zstd"
    assert metadata["format-version"] == 2

    assert {:error, %Error{kind: :table_not_found, retryable: false}} =
             Catalog.load_table(catalog, "analytics", "missing")

    assert {:error, %Error{kind: :namespace_already_exists}} =
             Catalog.create_namespace(catalog, "analytics")
  end

  test "namespaces can be created, listed, read and dropped", %{tmp_dir: dir} do
    catalog = catalog(dir)

    assert :ok = Catalog.create_namespace(catalog, ["analytics", "web"], %{"owner" => "ty"})
    assert {:ok, [["analytics"]]} = Catalog.list_namespaces(catalog)
    assert {:ok, [["analytics", "web"]]} = Catalog.list_namespaces(catalog, "analytics")
    assert {:ok, %{"owner" => "ty"}} = Catalog.get_namespace(catalog, ["analytics", "web"])
    assert {:ok, true} = Catalog.namespace_exists(catalog, ["analytics", "web"])

    assert :ok = Catalog.drop_namespace(catalog, ["analytics", "web"])
    assert {:ok, false} = Catalog.namespace_exists(catalog, ["analytics", "web"])

    assert {:error, %Error{kind: :namespace_not_found}} = Catalog.get_namespace(catalog, "nope")
  end

  test "tables can be listed, renamed and dropped", %{tmp_dir: dir} do
    catalog = catalog(dir)
    {:ok, _} = Catalog.create_table(catalog, "analytics", "events", events_schema())

    assert {:ok, ["events"]} = Catalog.list_tables(catalog, "analytics")
    assert {:ok, true} = Catalog.table_exists(catalog, "analytics", "events")

    assert :ok = Catalog.rename_table(catalog, {"analytics", "events"}, {"analytics", "clicks"})
    assert {:ok, ["clicks"]} = Catalog.list_tables(catalog, "analytics")

    assert :ok = Catalog.drop_table(catalog, "analytics", "clicks")
    assert {:ok, false} = Catalog.table_exists(catalog, "analytics", "clicks")
  end

  test "tables take a location, a format version and a partition spec by column name",
       %{tmp_dir: dir} do
    catalog = catalog(dir)

    schema =
      Iceberg.Schema.new([{"id", :long, required: true}, {"name", :string}, {"ts", :timestamptz}])

    {:ok, table} =
      Catalog.create_table(catalog, "analytics", "events", schema,
        partition_by: [{"ts", :day}, {"id", {:bucket, 4}}, "name"],
        location: "file://#{dir}/elsewhere",
        format_version: 1
      )

    metadata = Table.metadata(table)
    assert metadata["location"] == "file://#{dir}/elsewhere"
    assert metadata["format-version"] == 1

    assert [
             %{"name" => "ts_day", "transform" => "day"},
             %{"name" => "id_bucket", "transform" => "bucket[4]"},
             %{"name" => "name", "transform" => "identity"}
           ] = hd(metadata["partition-specs"])["fields"]

    assert {:error, %Error{kind: :data_invalid}} =
             Catalog.create_table(catalog, "analytics", "bad", schema, partition_by: ["missing"])

    for transform <- [:week, {:bucket, 0}, {:truncate, 0}, {:bucket, -1}] do
      assert_raise ArgumentError, ~r/unknown partition transform/, fn ->
        Catalog.create_table(catalog, "analytics", "bad", schema,
          partition_by: [{"id", transform}]
        )
      end
    end
  end

  test "unknown catalog kinds and bad arguments are reported" do
    assert {:error, %Error{kind: :feature_unsupported}} = Catalog.new(:nope, %{})
    assert_raise ArgumentError, fn -> Catalog.new(:memory, %{"warehouse" => 1}) end
  end

  test "a REST catalog connects on first use and reports what it cannot reach" do
    {:ok, catalog} = Catalog.new(:rest, %{"uri" => "http://127.0.0.1:1", "warehouse" => "w"})

    assert {:error, %Error{kind: :unexpected}} =
             Catalog.load_table(catalog, "analytics", "events", timeout: 10_000)
  end

  test "a REST catalog is sent the partition spec with its id" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listen)
    test = self()
    spawn_link(fn -> serve(listen, test) end)

    {:ok, catalog} =
      Catalog.new(:rest, %{"uri" => "http://127.0.0.1:#{port}", "warehouse" => "w"})

    Catalog.create_table(catalog, "analytics", "events", events_schema(),
      partition_by: [{"ts", :day}],
      timeout: 10_000
    )

    assert_receive {:create_table, request}, 10_000
    assert %{"spec-id" => 0, "fields" => [%{"transform" => "day"}]} = request["partition-spec"]
  end

  # A REST catalog that serves its config and refuses every other request, sending each body to `test`.
  defp serve(listen, test) do
    {:ok, socket} = :gen_tcp.accept(listen)
    spawn_link(fn -> serve(listen, test) end)
    respond(socket, test)
  end

  defp respond(socket, test) do
    with {:ok, head, body} <- request(socket, "") do
      if head =~ "/tables", do: send(test, {:create_table, JSON.decode!(body)})

      {status, json} =
        if head =~ "GET /v1/config",
          do: {"200 OK", ~s({"defaults":{},"overrides":{}})},
          else:
            {"400 Bad Request",
             ~s({"error":{"message":"no","type":"BadRequestException","code":400}})}

      :gen_tcp.send(
        socket,
        "HTTP/1.1 #{status}\r\ncontent-type: application/json\r\ncontent-length: #{byte_size(json)}\r\n\r\n#{json}"
      )

      respond(socket, test)
    end
  end

  defp request(socket, acc) do
    case :binary.split(acc, "\r\n\r\n") do
      [head, rest] ->
        length =
          String.to_integer(
            Regex.run(~r/content-length: (\d+)/i, head, capture: :all_but_first)
            |> then(&(&1 || ["0"]))
            |> hd()
          )

        with {:ok, body} <- body(socket, rest, length), do: {:ok, head, body}

      [_] ->
        with {:ok, data} <- :gen_tcp.recv(socket, 0), do: request(socket, acc <> data)
    end
  end

  defp body(_socket, rest, length) when byte_size(rest) >= length, do: {:ok, rest}

  defp body(socket, rest, length) do
    with {:ok, data} <- :gen_tcp.recv(socket, 0), do: body(socket, rest <> data, length)
  end

  test "calls past their timeout return a timeout error" do
    # A catalog that accepts connections and never answers.
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listen)

    spawn_link(fn ->
      {:ok, _socket} = :gen_tcp.accept(listen)
      Process.sleep(:infinity)
    end)

    {:ok, catalog} =
      Catalog.new(:rest, %{"uri" => "http://127.0.0.1:#{port}", "warehouse" => "w"})

    assert {:error, %Error{kind: :timeout, retryable: true}} =
             Catalog.load_table(catalog, "analytics", "events", timeout: 100)
  end
end
