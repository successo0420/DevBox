const tokenInput = document.querySelector("#token");
const connectButton = document.querySelector("#connect");
const connectionStatus = document.querySelector("#connection-status");
const methodInput = document.querySelector("#method");
const pathInput = document.querySelector("#path");
const bodyInput = document.querySelector("#body");
const confirmMutation = document.querySelector("#confirm-mutation");
const sendButton = document.querySelector("#send");
const output = document.querySelector("#result");
const responseMeta = document.querySelector("#response-meta");
const quickLinks = document.querySelector("#quick-links");
let apiToken = "";
let endpoints = [];

connectButton.addEventListener("click", async () => {
  apiToken = tokenInput.value.trim();
  connectionStatus.textContent = apiToken ? "Token held in this tab's memory" : "No token set";
  connectionStatus.className = `status ${apiToken ? "good" : ""}`;
  await loadEndpoints();
});

document.querySelector("#refresh").addEventListener("click", loadEndpoints);
sendButton.addEventListener("click", sendRequest);

async function loadEndpoints() {
  try {
    const response = await fetch("/openapi.json", { headers: authorizationHeaders() });
    const contract = await response.json();
    endpoints = Object.entries(contract.paths || {}).flatMap(([path, methods]) =>
      Object.keys(methods).map((method) => ({ path, method: method.toUpperCase() })),
    ).filter((endpoint) => endpoint.path.startsWith("/api/v1/") || endpoint.path === "/healthz");
    renderQuickLinks();
    if (!response.ok) showResponse(response, contract);
  } catch (error) {
    showFailure(error);
  }
}

function renderQuickLinks() {
  quickLinks.replaceChildren();
  for (const endpoint of endpoints) {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = `${endpoint.method} ${endpoint.path}`;
    button.addEventListener("click", () => {
      methodInput.value = endpoint.method;
      pathInput.value = endpoint.path.replaceAll(/\{([^}]+)\}/g, "$1");
      bodyInput.value = endpoint.method === "POST" ? "{}" : "";
      confirmMutation.checked = false;
    });
    quickLinks.append(button);
  }
}

async function sendRequest() {
  const method = methodInput.value;
  const path = pathInput.value.trim();
  if (!path.startsWith("/api/v1/") && path !== "/healthz") {
    output.textContent = "Only /api/v1/... and /healthz paths on this origin are allowed.";
    return;
  }
  if (path.startsWith("//") || path.includes("://") || path.includes("\\") || path.includes("..")) {
    output.textContent = "The request path is not valid.";
    return;
  }
  if (method !== "GET" && !confirmMutation.checked) {
    output.textContent = "Confirm that you understand this request may change state.";
    return;
  }
  const headers = authorizationHeaders();
  const options = { method, headers };
  if (method !== "GET") headers.set("Idempotency-Key", crypto.randomUUID());
  if (method !== "GET" && bodyInput.value.trim()) {
    try {
      JSON.parse(bodyInput.value);
    } catch {
      output.textContent = "Request body must be valid JSON.";
      return;
    }
    headers.set("Content-Type", "application/json");
    options.body = bodyInput.value;
  }

  sendButton.disabled = true;
  responseMeta.textContent = "Request in progress…";
  try {
    const response = await fetch(path, options);
    const contentType = response.headers.get("content-type") || "";
    const payload = contentType.includes("json") ? await response.json() : await response.text();
    showResponse(response, payload);
  } catch (error) {
    showFailure(error);
  } finally {
    sendButton.disabled = false;
  }
}

function authorizationHeaders() {
  const headers = new Headers();
  if (apiToken) headers.set("Authorization", `Bearer ${apiToken}`);
  return headers;
}

function showResponse(response, payload) {
  responseMeta.textContent = `${response.status} ${response.statusText} · ${response.headers.get("content-type") || "unknown content"}`;
  output.textContent = typeof payload === "string" ? payload : JSON.stringify(payload, null, 2);
}

function showFailure(error) {
  responseMeta.textContent = "Request failed";
  output.textContent = error instanceof Error ? error.message : "The request could not be completed.";
}

loadEndpoints();
