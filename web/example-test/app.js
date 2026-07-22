(function () {
  "use strict";

  var routes = {
    home: {
      title: "Home",
      description: "A small site that behaves like a production single-page application.",
      content: "Use the navigation above. The URL and content change without loading a new document.",
    },
    pricing: {
      title: "Pricing",
      description: "Simple plans for small, self-hosted analytics deployments.",
      content: "Route changes are tracked as page views inside the current document session.",
    },
    docs: {
      title: "Docs",
      description: "Install one tracker and let it observe your client-side router.",
      content: "TinyAnalytics instruments pushState, replaceState, popstate, and hashchange navigation.",
    },
    about: {
      title: "About",
      description: "TinyAnalytics is a write-only ingress for privacy-conscious websites.",
      content: "The session ends with the document lifecycle, not when the SPA changes routes.",
    },
  };

  var routeLabelElement = document.getElementById("route-label");
  var routeTitleElement = document.getElementById("route-title");
  var routeDescriptionElement = document.getElementById("route-description");
  var routeContentElement = document.getElementById("route-content");
  var currentPathElement = document.getElementById("current-path");
  var documentStatusElement = document.getElementById("document-status");
  var routeLinks = Array.prototype.slice.call(document.querySelectorAll("[data-route]"));
  var documentStartedAt = new Date().toLocaleTimeString();

  function currentRouteName() {
    var requestedRoute = new URL(window.location.href).searchParams.get("page") || "home";
    return Object.prototype.hasOwnProperty.call(routes, requestedRoute)
      ? requestedRoute
      : "home";
  }

  function render() {
    var routeName = currentRouteName();
    var route = routes[routeName];

    document.title = "TinyAnalytics SPA Example - " + route.title;
    routeLabelElement.textContent = "Client-side route";
    routeTitleElement.textContent = route.title;
    routeDescriptionElement.textContent = route.description;
    routeContentElement.textContent = route.content;
    currentPathElement.textContent =
      window.location.pathname + window.location.search + window.location.hash;
    documentStatusElement.textContent =
      "This document loaded at " + documentStartedAt + " and remains active across routes.";

    routeLinks.forEach(function (link) {
      var isActive = link.getAttribute("data-route") === routeName;
      link.classList.toggle("active", isActive);
      if (isActive) {
        link.setAttribute("aria-current", "page");
      } else {
        link.removeAttribute("aria-current");
      }
    });
  }

  routeLinks.forEach(function (link) {
    link.addEventListener("click", function (event) {
      if (
        event.defaultPrevented ||
        event.button !== 0 ||
        event.metaKey ||
        event.ctrlKey ||
        event.shiftKey ||
        event.altKey
      ) {
        return;
      }

      event.preventDefault();
      window.history.pushState({}, "", link.href);
      render();
    });
  });

  window.addEventListener("popstate", render);
  render();
})();
