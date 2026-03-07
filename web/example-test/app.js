(function () {
  "use strict";

  var summaryUrl = "http://localhost:9000/v0/summary?bucket=1h&index=0";
  var readToken =
    typeof window.TINYANALYTICS_READ_TOKEN === "string" ? window.TINYANALYTICS_READ_TOKEN : "";
  if (readToken) {
    summaryUrl += "&access_token=" + encodeURIComponent(readToken);
  }
  var refreshIntervalMillis = 2000;

  var currentPathElement = document.getElementById("current-path");
  var summaryMetaElement = document.getElementById("summary-meta");
  var summaryOutputElement = document.getElementById("summary-output");

  function setCurrentPath() {
    if (!currentPathElement) {
      return;
    }
    currentPathElement.textContent =
      window.location.pathname + window.location.search + window.location.hash;
  }

  function formatSummary(summary) {
    return JSON.stringify(summary, null, 2);
  }

  async function fetchSummary() {
    var response = await fetch(summaryUrl, {
      method: "GET",
      credentials: "omit",
      cache: "no-store",
    });
    if (!response.ok) {
      throw new Error("Summary request failed with status " + response.status);
    }
    return response.json();
  }

  async function refreshSummary() {
    if (!summaryOutputElement) {
      return;
    }
    try {
      var summary = await fetchSummary();
      summaryOutputElement.textContent = formatSummary(summary);
      if (summaryMetaElement) {
        summaryMetaElement.textContent = "Last refresh: " + new Date().toLocaleTimeString();
      }
    } catch (error) {
      summaryOutputElement.textContent = String(error);
      if (summaryMetaElement) {
        summaryMetaElement.textContent = "Last refresh failed";
      }
    }
  }

  setCurrentPath();
  void refreshSummary();
  window.setInterval(function () {
    void refreshSummary();
  }, refreshIntervalMillis);
})();
