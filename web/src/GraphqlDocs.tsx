import { GraphiQL } from "graphiql";
import { createGraphiQLFetcher } from "@graphiql/toolkit";
import "graphiql/setup-workers/vite";
import "graphiql/style.css";
import { ArrowDownToLine } from "lucide-react";

const fetcher = createGraphiQLFetcher({
  url: "/graphql",
  subscriptionUrl: `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/graphql`,
});
const defaultQuery = `query ReadQuery {\n  sql(catalog: "local", database: "public", sql: "SELECT 42 AS answer") {\n    queryId\n    engineUuid\n    backendUuid\n    columns { name dataType nullable }\n    rows\n    cursorUrl\n    flightTicket\n  }\n}\n\n# Select this operation to stream native batch boundaries as JSON rows.\nsubscription StreamBatches {\n  sqlBatches(catalog: "local", database: "public", sql: "SELECT n FROM generate_series(1, 20000) AS t(n)") {\n    queryId\n    engineUuid\n    backendUuid\n    columns { name dataType nullable }\n    rows\n  }\n}`;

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
            HTTP queries and WebSocket batch subscriptions ·{" "}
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
