import SwaggerUI from "swagger-ui";
import "swagger-ui/dist/swagger-ui.css";

SwaggerUI({
  dom_id: "#swagger-ui",
  url: "/docs/openapi.json",
  validatorUrl: "none",
  docExpansion: "list",
  defaultModelsExpandDepth: 1,
  supportedSubmitMethods: ["get", "post"],
  displayRequestDuration: true,
});
