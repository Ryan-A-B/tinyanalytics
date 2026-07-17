(function () {
  "use strict";

  var currentPathElement = document.getElementById("current-path");
  var summaryMetaElement = document.getElementById("summary-meta");
  var summaryOutputElement = document.getElementById("summary-output");

  if (currentPathElement) {
    currentPathElement.textContent =
      window.location.pathname + window.location.search + window.location.hash;
  }
  if (summaryMetaElement) {
    summaryMetaElement.textContent = "Ingress is write-only";
  }
  if (summaryOutputElement) {
    summaryOutputElement.textContent =
      "Configure a separate projection process to display analytics summaries.";
  }
})();
