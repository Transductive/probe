import { GraphiQL } from "graphiql";
import { createGraphiQLFetcher } from "@graphiql/toolkit";
import "graphiql/setup-workers/vite";
import "graphiql/style.css";
import { ArrowDownToLine } from "lucide-react";

const fetcher = createGraphiQLFetcher({
  url: "/graphql",
  subscriptionUrl: `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/graphql`,
});
const defaultQuery = `query ReadQuery {
  sql(catalog: "local", database: "public", sql: "SELECT 42 AS answer") {
    ...Result
  }
}

fragment Result on ResultEnvelope {
  queryId
  engineUuid
  backendUuid
  columns { name dataType nullable }
  rows
  cursorUrl
  flightTicket
}

# To stream batches, replace the document above with this subscription.
# subscription StreamBatches {
#   sqlBatches(catalog: "local", database: "public", sql: "SELECT n FROM generate_series(1, 20000) AS t(n)") {
#     queryId
#     columns { name dataType nullable }
#     rows
#   }
# }`;

export default function GraphqlDocs() {
  return (
    <div className="page docs-page">
      <div className="page-heading">
        <div>
          <a className="back-link" href="#/docs">
            API Reference
          </a>
          <h1>GraphQL</h1>
          <p>
            One SQL operation per document, with an optional fragment. HTTP queries and WebSocket batch subscriptions ·{" "}
            <code>graphql-transport-ws</code>.
          </p>
        </div>
        <a className="outline-button" href="/docs/schema.graphql" download>
          GraphQL SDL <ArrowDownToLine size={16} />
        </a>
      </div>
      <div className="graphiql-shell">
        <GraphiQL fetcher={fetcher} defaultQuery={defaultQuery} />
      </div>
    </div>
  );
}
