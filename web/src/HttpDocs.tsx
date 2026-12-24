import { ArrowDownToLine } from "lucide-react";

export default function HttpDocs() {
  return (
    <div className="page docs-page">
      <div className="page-heading">
        <div>
          <a className="back-link" href="#/docs">
            API Reference
          </a>
          <h1>HTTP API</h1>
          <p>
            SQL submission, result cursors, catalog management and pool
            telemetry.
          </p>
        </div>
        <a className="outline-button" href="/docs/openapi.json" download>
          OpenAPI JSON <ArrowDownToLine size={16} />
        </a>
      </div>
      <div className="swagger-shell">
        <iframe title="Swagger UI for Probe HTTP API" src="/swagger.html" />
      </div>
    </div>
  );
}
