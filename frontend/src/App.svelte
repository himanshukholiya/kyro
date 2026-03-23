<script>
  import { onDestroy, onMount } from "svelte";
  import { flip } from "svelte/animate";
  import { fade, slide } from "svelte/transition";
  import ClusterConfigPage from "./ClusterConfigPage.svelte";

  const SETTINGS_KEY = "kyro.ui.settings.v1";
  const LEGACY_SETTINGS_KEY = "kyro.ui.settings.v0";
  const DEFAULT_SETTINGS = {
    fineThreshold: 10_000,
    lowThreshold: 50_000,
    criticalThreshold: 1_000_000,
    refreshIntervalSeconds: 10,
    compactNumbers: true,
    pulseCritical: true,
    showOverview: true,
    reduceMotion: false,
    themeMode: "dark",
    sidebarCollapsed: false
  };
  const ADVANCED_SETTINGS_PLACEHOLDER = '{"request_timeout_ms": 20000}';
  const SECURITY_PROTOCOLS = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"];
  const SASL_MECHANISMS = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

  function createBootstrapServer() {
    return { host: "", port: "" };
  }

  function createEmptyClusterForm() {
    return {
      name: "",
      read_only: false,
      bootstrap_servers: [createBootstrapServer()],
      security_protocol: "PLAINTEXT",
      sasl_mechanism: "SCRAM-SHA-512",
      sasl_username: "",
      sasl_password: "",
      truststore_location: "",
      truststore_password: "",
      client_settings: ""
    };
  }

  let clusters = [];
  let activeCluster = "";
  let autoMode = false;
  let lastUpdated = null;
  let topics = [];
  let expandedTopic = null;
  let partitionCache = {};

  let isLoadingSnapshot = false;
  let isSavingCluster = false;
  let isTestingCluster = false;
  let isUploadingTruststore = false;
  let isLoadingPartition = false;
  let showAddCluster = false;
  let refreshError = "";
  let clusterFormFeedback = null;
  let showSettings = false;

  let referenceMaxLag = 0;
  let timestampPulse = false;
  let refreshFlash = false;
  let recentlyUpdatedTopics = {};
  let previousLagByTopic = {};

  let appSettings = { ...DEFAULT_SETTINGS };
  let settingsDraft = { ...DEFAULT_SETTINGS };

  let clusterForm = createEmptyClusterForm();
  let truststoreInputKey = 0;

  let autoRefreshTimer = null;
  let timestampPulseTimer = null;
  let refreshFlashTimer = null;
  let lagPulseTimer = null;
  let partitionFetchCounter = 0;

  $: sortedTopics = [...topics].sort(
    (left, right) => right.aggregated_topic_lag - left.aggregated_topic_lag
  );
  $: worstLag = sortedTopics.length ? sortedTopics[0].aggregated_topic_lag : 0;
  $: worstTopicName = sortedTopics.length ? sortedTopics[0].topic : "-";

  $: groupedTopics = {
    critical: sortedTopics.filter((topic) => topic.aggregated_topic_lag > appSettings.criticalThreshold),
    high: sortedTopics.filter(
      (topic) =>
        topic.aggregated_topic_lag >= appSettings.lowThreshold &&
        topic.aggregated_topic_lag <= appSettings.criticalThreshold
    ),
    low: sortedTopics.filter((topic) => topic.aggregated_topic_lag < appSettings.lowThreshold)
  };

  $: sections = [
    { key: "critical", items: groupedTopics.critical },
    { key: "high", items: groupedTopics.high },
    { key: "low", items: groupedTopics.low }
  ];

  $: improvingCount = sortedTopics.filter((topic) => topic.trend === "down").length;
  $: rulerTicks = buildRulerTicks(referenceMaxLag || normalizeScale(worstLag, "coarse"));
  $: {
    const cadence = Math.max(1, Number(appSettings.refreshIntervalSeconds) || 10) * 1000;
    if (autoMode) {
      startAutoRefreshTimer(cadence);
    } else {
      stopAutoRefreshTimer();
    }
  }

  $: applyTheme(appSettings.themeMode);

  function normalizeSettings(source) {
    const fine = Math.max(0, Number(source.fineThreshold) || DEFAULT_SETTINGS.fineThreshold);
    const low = Math.max(fine + 1, Number(source.lowThreshold) || DEFAULT_SETTINGS.lowThreshold);
    const critical = Math.max(
      low + 1,
      Number(source.criticalThreshold) || DEFAULT_SETTINGS.criticalThreshold
    );

    const cadenceSeconds = Math.max(
      1,
      Number(source.refreshIntervalSeconds) || DEFAULT_SETTINGS.refreshIntervalSeconds
    );
    const themeMode = source.themeMode === "light" ? "light" : "dark";

    return {
      fineThreshold: fine,
      lowThreshold: low,
      criticalThreshold: critical,
      refreshIntervalSeconds: cadenceSeconds,
      compactNumbers: Boolean(source.compactNumbers),
      pulseCritical: Boolean(source.pulseCritical),
      showOverview: Boolean(source.showOverview),
      reduceMotion: Boolean(source.reduceMotion),
      themeMode,
      sidebarCollapsed: Boolean(source.sidebarCollapsed)
    };
  }

  function loadSettings() {
    try {
      const raw = localStorage.getItem(SETTINGS_KEY) ?? localStorage.getItem(LEGACY_SETTINGS_KEY);
      if (!raw) return;
      const parsed = JSON.parse(raw);
      appSettings = normalizeSettings({ ...DEFAULT_SETTINGS, ...parsed });
    } catch {
      appSettings = { ...DEFAULT_SETTINGS };
    }
  }

  function persistSettings() {
    localStorage.setItem(SETTINGS_KEY, JSON.stringify(appSettings));
  }

  function openSettings() {
    settingsDraft = { ...appSettings };
    showSettings = true;
  }

  function saveSettings() {
    appSettings = normalizeSettings({ ...settingsDraft });
    persistSettings();
    showSettings = false;
  }

  function applyTheme(themeMode) {
    if (typeof document === "undefined") return;
    document.documentElement.setAttribute("data-theme", themeMode === "light" ? "light" : "dark");
  }

  function toggleSidebar() {
    appSettings = normalizeSettings({
      ...appSettings,
      sidebarCollapsed: !appSettings.sidebarCollapsed
    });
    persistSettings();
  }

  function normalizeScale(value, mode = "coarse") {
    const numeric = Number(value) || 0;
    if (numeric <= 0) return 1;

    const power = Math.floor(Math.log10(numeric));
    const base = 10 ** power;
    const scaled = numeric / base;

    const coarseSteps = [1, 2, 3, 5, 10];
    const tightSteps = [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 10];
    const steps = mode === "tight" ? tightSteps : coarseSteps;

    for (const step of steps) {
      if (scaled <= step) {
        return step * base;
      }
    }

    return 10 * base;
  }

  function normalizeTickStep(rawStep) {
    if (rawStep <= 0) return 1;
    const power = Math.floor(Math.log10(rawStep));
    const base = 10 ** power;
    const scaled = rawStep / base;

    if (scaled <= 1) return base;
    if (scaled <= 2) return 2 * base;
    if (scaled <= 2.5) return 2.5 * base;
    if (scaled <= 5) return 5 * base;
    return 10 * base;
  }

  function buildRulerTicks(scaleMax) {
    if (!scaleMax || scaleMax <= 0) {
      return [0, 1];
    }

    const step = normalizeTickStep(scaleMax / 4);
    const ticks = [0];

    for (let value = step; value < scaleMax; value += step) {
      ticks.push(Math.round(value));
    }

    ticks.push(Math.round(scaleMax));
    return [...new Set(ticks)];
  }

  function updateReferenceScale(incomingTopics) {
    const currentMax = incomingTopics.length
      ? Math.max(...incomingTopics.map((topic) => topic.aggregated_topic_lag || 0))
      : 0;

    if (currentMax <= 0) {
      referenceMaxLag = 0;
      return;
    }

    if (referenceMaxLag === 0) {
      referenceMaxLag = normalizeScale(currentMax, "coarse");
      return;
    }

    if (currentMax > referenceMaxLag) {
      referenceMaxLag = normalizeScale(currentMax, "coarse");
    }
  }

  function resetReferenceScale() {
    const currentMax = sortedTopics.length
      ? Math.max(...sortedTopics.map((topic) => topic.aggregated_topic_lag || 0))
      : 0;
    referenceMaxLag = currentMax > 0 ? normalizeScale(currentMax, "tight") : 0;
  }

  function formatLag(value) {
    const numeric = Number(value) || 0;
    const absolute = Math.abs(numeric);

    if (!appSettings.compactNumbers) {
      return new Intl.NumberFormat().format(Math.round(numeric));
    }

    if (absolute >= 1_000_000) {
      const precision = absolute >= 10_000_000 ? 1 : 2;
      return `${(numeric / 1_000_000).toFixed(precision)}M`;
    }

    if (absolute >= 1_000) {
      const precision = absolute >= 100_000 ? 1 : 2;
      return `${(numeric / 1_000).toFixed(precision)}K`;
    }

    return `${Math.round(numeric)}`;
  }

  function formatRulerTick(value) {
    const numeric = Math.round(Number(value) || 0);
    if (numeric >= 1_000_000) {
      const roundedMillions = Math.round((numeric / 1_000_000) * 10) / 10;
      return Number.isInteger(roundedMillions)
        ? `${roundedMillions.toFixed(0)}M`
        : `${roundedMillions.toFixed(1)}M`;
    }
    if (numeric >= 1000) {
      return `${Math.round(numeric / 1000)}K`;
    }
    return `${numeric}`;
  }

  function formatTimestamp(value) {
    if (!value) return "Never";
    return new Date(value).toLocaleString();
  }

  function severityClass(lag) {
    if (lag > appSettings.criticalThreshold) return "critical";
    if (lag >= appSettings.lowThreshold) return "orange";
    if (lag >= appSettings.fineThreshold) return "amber";
    return "green";
  }

  function trendText(trend) {
    if (trend === "up") return "▲ Rising";
    if (trend === "down") return "▼ Falling";
    return "▬ Stable";
  }

  function trendClass(topic) {
    if (topic.trend === "down") return "trend-falling";
    if (topic.trend === "up") return "trend-rising";
    return "trend-stable";
  }

  function trendRateText(topic) {
    if (topic.trend === "down" && topic.reduction_rate > 0) {
      return `${formatLag(topic.reduction_rate)}/s`;
    }
    if (topic.trend === "up") {
      return `+${formatLag(Math.abs(topic.lag_delta))}`;
    }
    return "0/s";
  }

  function peakPercent(topic) {
    if (!referenceMaxLag) return 0;
    return (topic.aggregated_topic_lag / referenceMaxLag) * 100;
  }

  function rulerDotPosition(topic) {
    if (!referenceMaxLag) return 0;
    return Math.min((topic.aggregated_topic_lag / referenceMaxLag) * 100, 100);
  }

  function miniBarWidth(partitionLag, topicLag) {
    const denominator = Math.max(Number(topicLag) || 0, 0);
    if (denominator <= 0) return "0%";
    const width = (partitionLag.lag_value / denominator) * 100;
    return `${Math.max(width, partitionLag.lag_value > 0 ? 2 : 0)}%`;
  }

  function sectionLabel(section) {
    if (section === "critical") {
      return `CRITICAL (>${formatLag(appSettings.criticalThreshold)})`;
    }
    if (section === "high") {
      return `HIGH (${formatLag(appSettings.lowThreshold)} - ${formatLag(appSettings.criticalThreshold)})`;
    }
    return `LOW (<${formatLag(appSettings.lowThreshold)})`;
  }

  function pulseTimestamp() {
    timestampPulse = true;
    clearTimeout(timestampPulseTimer);
    timestampPulseTimer = setTimeout(() => {
      timestampPulse = false;
    }, 500);
  }

  function triggerRefreshFeedback() {
    refreshFlash = true;
    clearTimeout(refreshFlashTimer);
    refreshFlashTimer = setTimeout(() => {
      refreshFlash = false;
    }, 420);
  }

  function markLagUpdates(nextTopics) {
    const changed = [];
    for (const topic of nextTopics) {
      const previous = previousLagByTopic[topic.topic];
      if (previous !== undefined && previous !== topic.aggregated_topic_lag) {
        changed.push(topic.topic);
      }
    }

    previousLagByTopic = Object.fromEntries(
      nextTopics.map((topic) => [topic.topic, topic.aggregated_topic_lag])
    );

    if (!changed.length) return;

    const pulseMap = {};
    for (const topicName of changed) {
      pulseMap[topicName] = true;
    }
    recentlyUpdatedTopics = pulseMap;

    clearTimeout(lagPulseTimer);
    lagPulseTimer = setTimeout(() => {
      recentlyUpdatedTopics = {};
    }, 700);
  }

  async function api(path, options = {}) {
    const headers = new Headers(options.headers || {});
    if (!(options.body instanceof FormData) && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }

    const response = await fetch(path, {
      ...options,
      headers
    });

    let payload = {};
    try {
      payload = await response.json();
    } catch {
      payload = {};
    }

    if (!response.ok) {
      throw new Error(payload.detail || payload.message || "Request failed.");
    }

    return payload;
  }

  function clusterUsesSasl() {
    return clusterForm.security_protocol === "SASL_PLAINTEXT" || clusterForm.security_protocol === "SASL_SSL";
  }

  function openAddClusterPage() {
    showAddCluster = true;
    refreshError = "";
    clusterFormFeedback = null;
  }

  function closeAddClusterPage() {
    showAddCluster = false;
    clusterFormFeedback = null;
  }

  function setClusterFormFeedback(kind, message, details = null) {
    clusterFormFeedback = kind ? { kind, message, details } : null;
  }

  function clearClusterFormFeedback() {
    clusterFormFeedback = null;
  }

  function buildClusterPayload({ requireName } = { requireName: true }) {
    const name = clusterForm.name.trim();
    const normalizedServers = clusterForm.bootstrap_servers
      .map((server) => ({
        host: server.host.trim(),
        port: server.port.trim()
      }))
      .filter((server) => server.host || server.port);

    if (requireName && !name) {
      throw new Error("Cluster name is required.");
    }

    if (normalizedServers.length === 0) {
      throw new Error("At least one bootstrap server is required.");
    }

    if (normalizedServers.some((server) => !server.host || !server.port)) {
      throw new Error("Each bootstrap server entry must include both host and port.");
    }

    if (clusterUsesSasl() && (!clusterForm.sasl_username.trim() || !clusterForm.sasl_password.trim())) {
      throw new Error("SASL username and password are required for SASL-secured clusters.");
    }

    let parsedSettings = {};
    if (clusterForm.client_settings.trim()) {
      try {
        parsedSettings = JSON.parse(clusterForm.client_settings);
      } catch {
        throw new Error("Client settings must be valid JSON.");
      }

      if (!parsedSettings || typeof parsedSettings !== "object" || Array.isArray(parsedSettings)) {
        throw new Error("Advanced client settings must be a JSON object.");
      }
    }

    return {
      name,
      bootstrap_servers: normalizedServers.map((server) => `${server.host}:${server.port}`),
      read_only: clusterForm.read_only,
      security_protocol: clusterForm.security_protocol,
      sasl_mechanism: clusterUsesSasl() ? clusterForm.sasl_mechanism : null,
      sasl_username: clusterUsesSasl() ? clusterForm.sasl_username.trim() : null,
      sasl_password: clusterUsesSasl() ? clusterForm.sasl_password : null,
      truststore_location: clusterForm.truststore_location.trim() || null,
      truststore_password: clusterForm.truststore_password || null,
      client_settings: parsedSettings
    };
  }

  function addBootstrapServer() {
    clusterFormFeedback = null;
    clusterForm = {
      ...clusterForm,
      bootstrap_servers: [...clusterForm.bootstrap_servers, createBootstrapServer()]
    };
  }

  function removeBootstrapServer(index) {
    if (clusterForm.bootstrap_servers.length === 1) {
      return;
    }

    clusterFormFeedback = null;
    clusterForm = {
      ...clusterForm,
      bootstrap_servers: clusterForm.bootstrap_servers.filter((_, itemIndex) => itemIndex !== index)
    };
  }

  function updateBootstrapServer(index, field, value) {
    clusterFormFeedback = null;
    clusterForm = {
      ...clusterForm,
      bootstrap_servers: clusterForm.bootstrap_servers.map((server, itemIndex) =>
        itemIndex === index ? { ...server, [field]: value } : server
      )
    };
  }

  function resetTruststore() {
    clusterFormFeedback = null;
    clusterForm = {
      ...clusterForm,
      truststore_location: "",
      truststore_password: ""
    };
    truststoreInputKey += 1;
  }

  async function uploadTruststore(event) {
    const file = event.currentTarget.files?.[0];
    if (!file) return;

    isUploadingTruststore = true;
    clusterFormFeedback = null;

    try {
      const formData = new FormData();
      formData.append("file", file);
      const payload = await api("/api/uploads/truststore", {
        method: "POST",
        body: formData
      });

      clusterForm = {
        ...clusterForm,
        truststore_location: payload.location || ""
      };
      truststoreInputKey += 1;
    } catch (error) {
      setClusterFormFeedback("error", error.message);
    } finally {
      isUploadingTruststore = false;
    }
  }

  function startAutoRefreshTimer(intervalMs) {
    stopAutoRefreshTimer();
    autoRefreshTimer = setInterval(() => {
      fetchSnapshot(false);
    }, intervalMs);
  }

  function stopAutoRefreshTimer() {
    if (autoRefreshTimer) {
      clearInterval(autoRefreshTimer);
      autoRefreshTimer = null;
    }
  }

  onMount(async () => {
    loadSettings();
    await loadClusters();
    if (activeCluster) {
      await fetchSnapshot(true);
    }
  });

  onDestroy(() => {
    stopAutoRefreshTimer();
    clearTimeout(timestampPulseTimer);
    clearTimeout(refreshFlashTimer);
    clearTimeout(lagPulseTimer);
  });

  async function loadClusters() {
    refreshError = "";
    try {
      const payload = await api("/api/clusters");
      clusters = payload.clusters || [];
      activeCluster = payload.active_cluster || "";
      autoMode = Boolean(payload.auto_mode);
      lastUpdated = payload.last_updated;
    } catch (error) {
      refreshError = error.message;
    }
  }

  async function refreshPartitionData(topicName, showLoader = true) {
    if (!topicName) return;

    const requestId = ++partitionFetchCounter;
    if (showLoader) {
      isLoadingPartition = true;
    }

    try {
      const payload = await api(`/api/topics/${encodeURIComponent(topicName)}/partitions`);
      if (requestId !== partitionFetchCounter) return;

      partitionCache = {
        ...partitionCache,
        [topicName]: payload.partitions || []
      };
    } catch (error) {
      refreshError = error.message;
    } finally {
      if (showLoader && requestId === partitionFetchCounter) {
        isLoadingPartition = false;
      }
    }
  }

  async function fetchSnapshot(refresh) {
    if (!activeCluster) {
      topics = [];
      referenceMaxLag = 0;
      return;
    }

    isLoadingSnapshot = true;
    refreshError = "";

    try {
      const payload = await api(`/api/lag-snapshot?refresh=${refresh ? "true" : "false"}`);
      const nextTopics = payload.topics || [];

      topics = nextTopics;
      markLagUpdates(nextTopics);
      updateReferenceScale(nextTopics);
      lastUpdated = payload.last_updated;
      autoMode = Boolean(payload.auto_mode);
      pulseTimestamp();
      triggerRefreshFeedback();

      if (expandedTopic && !nextTopics.some((topic) => topic.topic === expandedTopic)) {
        expandedTopic = null;
      }

      if (expandedTopic) {
        void refreshPartitionData(expandedTopic, false);
      }
    } catch (error) {
      refreshError = error.message;
    } finally {
      isLoadingSnapshot = false;
    }
  }

  async function switchCluster(name) {
    if (!name || name === activeCluster) return;

    refreshError = "";
    expandedTopic = null;
    partitionCache = {};
    referenceMaxLag = 0;

    try {
      const payload = await api("/api/clusters/switch", {
        method: "POST",
        body: JSON.stringify({ name })
      });
      activeCluster = payload.active_cluster;
      await fetchSnapshot(true);
    } catch (error) {
      refreshError = error.message;
    }
  }

  async function testClusterConnection() {
    let payload;
    try {
      payload = buildClusterPayload({ requireName: false });
    } catch (error) {
      setClusterFormFeedback("error", error.message);
      return;
    }

    isTestingCluster = true;
    setClusterFormFeedback(null);

    try {
      const result = await api("/api/clusters/test", {
        method: "POST",
        body: JSON.stringify(payload)
      });

      setClusterFormFeedback("success", result.message, {
        broker_count: result.broker_count,
        consumer_group_count: result.consumer_group_count,
        cluster_id: result.cluster_id
      });
    } catch (error) {
      setClusterFormFeedback("error", error.message);
    } finally {
      isTestingCluster = false;
    }
  }

  async function submitCluster() {
    let payload;
    try {
      payload = buildClusterPayload({ requireName: true });
    } catch (error) {
      setClusterFormFeedback("error", error.message);
      return;
    }

    isSavingCluster = true;
    setClusterFormFeedback(null);

    try {
      await api("/api/clusters", {
        method: "POST",
        body: JSON.stringify(payload)
      });

      clusterForm = createEmptyClusterForm();
      truststoreInputKey += 1;
      closeAddClusterPage();

      await loadClusters();
      referenceMaxLag = 0;
      await fetchSnapshot(true);
    } catch (error) {
      setClusterFormFeedback("error", error.message);
    } finally {
      isSavingCluster = false;
    }
  }

  async function addDemoCluster() {
    isSavingCluster = true;
    refreshError = "";
    try {
      await api("/api/clusters/demo", {
        method: "POST",
        body: JSON.stringify({ name: "demo-local" })
      });
      await loadClusters();
      referenceMaxLag = 0;
      await fetchSnapshot(true);
    } catch (error) {
      refreshError = error.message;
    } finally {
      isSavingCluster = false;
    }
  }

  async function toggleAutoMode() {
    refreshError = "";

    try {
      const payload = await api("/api/auto-mode", {
        method: "POST",
        body: JSON.stringify({ enabled: !autoMode })
      });
      autoMode = Boolean(payload.auto_mode);
      if (autoMode) {
        await fetchSnapshot(true);
      }
    } catch (error) {
      refreshError = error.message;
    }
  }

  async function toggleDetails(topicName) {
    if (expandedTopic === topicName) {
      expandedTopic = null;
      return;
    }

    expandedTopic = topicName;
    await refreshPartitionData(topicName, true);
  }
</script>

<div class={`app-shell ${appSettings.sidebarCollapsed ? "sidebar-collapsed" : ""} ${refreshFlash ? "is-refreshing" : ""}`}>
  <div class="ambient"></div>

  <aside class="sidebar">
    <button
      class="sidebar-edge-toggle"
      aria-label={appSettings.sidebarCollapsed ? "Expand side panel" : "Collapse side panel"}
      title={appSettings.sidebarCollapsed ? "Expand side panel" : "Collapse side panel"}
      on:click|stopPropagation={toggleSidebar}
    >
      {appSettings.sidebarCollapsed ? "▸" : "◂"}
    </button>

    <div class="sidebar-content">
      <div class="brand-wrap">
        <h1>KYRO</h1>
        <p class="kicker">STREAM OBSERVABILITY</p>
      </div>

      <div class="sidebar-header-row">
        <h2>Clusters</h2>
        <div class="sidebar-actions">
          <button
            class="ghost small add-cluster-btn"
            aria-label={showAddCluster ? "Close add cluster page" : "Open add cluster page"}
            title={showAddCluster ? "Close add cluster page" : "Open add cluster page"}
            on:click={showAddCluster ? closeAddClusterPage : openAddClusterPage}
          >
            {showAddCluster ? "Back" : "Add Cluster"}
          </button>
        </div>
      </div>

      <button class="primary small demo-btn" on:click={addDemoCluster} disabled={isSavingCluster || isTestingCluster}>
        Add Demo Stream
      </button>

      <div class="cluster-list">
        {#if clusters.length === 0}
          <p class="muted">No clusters configured yet.</p>
        {:else}
          {#each clusters as cluster}
            <button
              class={`cluster-item ${cluster.name === activeCluster ? "active" : ""}`}
              on:click={() => switchCluster(cluster.name)}
            >
              <span class="name">{cluster.name}</span>
              <span class="servers">{cluster.bootstrap_servers.join(", ")}</span>
              {#if cluster.connection?.security_protocol || cluster.read_only}
                <span class="cluster-meta">
                  {cluster.connection?.security_protocol || "PLAINTEXT"}
                  {cluster.read_only ? " · Read-only" : ""}
                </span>
              {/if}
            </button>
          {/each}
        {/if}
      </div>
    </div>
  </aside>

  <main class="content-wrap">
    {#if showAddCluster}
      <ClusterConfigPage
        clusterForm={clusterForm}
        securityProtocols={SECURITY_PROTOCOLS}
        saslMechanisms={SASL_MECHANISMS}
        advancedSettingsPlaceholder={ADVANCED_SETTINGS_PLACEHOLDER}
        isSavingCluster={isSavingCluster}
        isTestingCluster={isTestingCluster}
        isUploadingTruststore={isUploadingTruststore}
        truststoreInputKey={truststoreInputKey}
        feedback={clusterFormFeedback}
        onClose={closeAddClusterPage}
        onSubmit={submitCluster}
        onTest={testClusterConnection}
        onAddBootstrapServer={addBootstrapServer}
        onRemoveBootstrapServer={removeBootstrapServer}
        onUpdateBootstrapServer={updateBootstrapServer}
        onResetTruststore={resetTruststore}
        onUploadTruststore={uploadTruststore}
        onClearFeedback={clearClusterFormFeedback}
      />
    {:else}
      <section class={`cluster-summary panel ${refreshFlash ? "is-refreshing" : ""}`}>
        <header class="topbar">
          <div class="title-wrap">
            <h2>{activeCluster || "No cluster selected"}</h2>
            <p class={`last-updated ${timestampPulse ? "is-updating" : ""}`}>
              Last updated: <strong>{formatTimestamp(lastUpdated)}</strong>
            </p>
          </div>

          <div class="controls">
            <button class="header-btn" on:click={() => fetchSnapshot(true)} disabled={!activeCluster}>
              {isLoadingSnapshot ? "Refreshing..." : "Refresh Now"}
            </button>

            <button class="header-btn" on:click={resetReferenceScale} disabled={!activeCluster}>
              Reset Peak
            </button>

            <button class="header-btn" on:click={openSettings}>
              Settings
            </button>

            <button
              class={`header-btn ${autoMode ? "enabled" : ""}`}
              on:click={toggleAutoMode}
              disabled={!activeCluster}
            >
              {autoMode ? "Auto Mode ON" : "Auto Mode OFF"}
            </button>
          </div>
        </header>

        {#if activeCluster && appSettings.showOverview}
          <div class="summary-divider"></div>
          <div class="overview-grid">
            <div class="overview-item">
              <span>Total Topics With Lag</span>
              <strong>{sortedTopics.length}</strong>
            </div>
            <div class="overview-item">
              <span>Worst Topic</span>
              <strong>{worstTopicName}</strong>
            </div>
            <div class="overview-item">
              <span>Highest Lag</span>
              <strong>{formatLag(worstLag)}</strong>
            </div>
            <div class="overview-item">
              <span>Topics Improving</span>
              <strong>{improvingCount}/{sortedTopics.length || 0}</strong>
            </div>
          </div>
        {/if}
      </section>

      {#if refreshError}
        <p class="error panel" transition:fade={{ duration: appSettings.reduceMotion ? 0 : 170 }}>
          {refreshError}
        </p>
      {/if}

      <section class="card-stack">
        {#if !activeCluster}
          <div class="empty panel">
            <h3>Start by adding a Kafka cluster</h3>
            <p>Use the left sidebar to add one or more cluster configurations.</p>
          </div>
        {:else if sortedTopics.length === 0}
          <div class="empty panel">
            <h3>No lagging topics</h3>
            <p>Peak scale resets automatically when lag reaches zero.</p>
          </div>
        {:else}
          {#each sections as section}
            {#if section.items.length}
              <div class={`section-header section-${section.key}`}>{sectionLabel(section.key)}</div>
              {#each section.items as topic (topic.topic)}
                <article
                  class={`topic-card panel severity-${severityClass(topic.aggregated_topic_lag)} ${
                    severityClass(topic.aggregated_topic_lag) === "critical" && appSettings.pulseCritical
                      ? "pulse"
                      : ""
                  } ${topic.topic === worstTopicName ? "is-worst" : ""} ${
                    recentlyUpdatedTopics[topic.topic] ? "lag-updated" : ""
                  }`}
                  animate:flip={{ duration: appSettings.reduceMotion ? 0 : 260 }}
                  out:fade={{ duration: appSettings.reduceMotion ? 0 : 170 }}
                  in:fade={{ duration: appSettings.reduceMotion ? 0 : 170 }}
                >
                  <div class="card-top">
                    <h3>{topic.topic}</h3>
                    <span class={`trend-badge ${trendClass(topic)}`}>{trendText(topic.trend)}</span>
                  </div>

                  <div class="metric-row">
                    <p class="lag-main">
                      <span class="lag-label">Lag:</span>
                      <strong>{formatLag(topic.aggregated_topic_lag)}</strong>
                    </p>
                    <p class="trend-main">
                      {trendRateText(topic)}
                      <span>{Math.round(peakPercent(topic))}%</span>
                    </p>
                  </div>

                  <div class="ruler-wrap">
                    <div class="ruler-line">
                      <span class="ruler-progress" style={`width: ${rulerDotPosition(topic)}%`}></span>
                      <span class="ruler-guide" style={`left: ${rulerDotPosition(topic)}%`}></span>
                      <span class="ruler-dot" style={`left: ${rulerDotPosition(topic)}%`}></span>
                    </div>
                    <div class="ruler-labels">
                      {#each rulerTicks as tick}
                        <span>{formatRulerTick(tick)}</span>
                      {/each}
                    </div>
                  </div>

                  <div class="card-actions">
                    <button class="ghost small" on:click={() => toggleDetails(topic.topic)}>
                      {expandedTopic === topic.topic ? "Details ▲" : "Details ▼"}
                    </button>
                  </div>

                  {#if expandedTopic === topic.topic}
                    <div
                      class="partition-view"
                      transition:slide={{ duration: appSettings.reduceMotion ? 0 : 180 }}
                    >
                      {#if isLoadingPartition && !partitionCache[topic.topic]}
                        <p class="muted">Loading partition data...</p>
                      {:else if !partitionCache[topic.topic] || partitionCache[topic.topic].length === 0}
                        <p class="muted">No partition lag data available.</p>
                      {:else}
                        <table>
                          <thead>
                            <tr>
                              <th>Partition</th>
                              <th>Lag</th>
                              <th>Visual</th>
                            </tr>
                          </thead>
                          <tbody>
                            {#each partitionCache[topic.topic] as part}
                              <tr>
                                <td>{part.partition}</td>
                                <td>{formatLag(part.lag_value)}</td>
                                <td>
                                  <div class="mini-track">
                                    <div
                                      class="mini-fill"
                                      style={`width: ${miniBarWidth(part, topic.aggregated_topic_lag)}`}
                                    ></div>
                                  </div>
                                </td>
                              </tr>
                            {/each}
                          </tbody>
                        </table>
                      {/if}
                    </div>
                  {/if}
                </article>
              {/each}
            {/if}
          {/each}
        {/if}
      </section>
    {/if}
  </main>

  {#if showSettings}
    <div
      class="settings-backdrop"
      role="button"
      tabindex="0"
      transition:fade={{ duration: appSettings.reduceMotion ? 0 : 120 }}
      on:click|self={() => (showSettings = false)}
      on:keydown={(event) => {
        if (event.key === "Escape" || event.key === "Enter") {
          showSettings = false;
        }
      }}
    >
      <section class="settings-modal panel" transition:slide={{ duration: appSettings.reduceMotion ? 0 : 160 }}>
        <h3>App Settings</h3>

        <label>
          Fine Threshold (&lt; this = green)
          <input type="number" min="0" bind:value={settingsDraft.fineThreshold} />
        </label>

        <label>
          Low Threshold (start of HIGH section)
          <input type="number" min="1" bind:value={settingsDraft.lowThreshold} />
        </label>

        <label>
          Critical Threshold (&gt; this = CRITICAL)
          <input type="number" min="2" bind:value={settingsDraft.criticalThreshold} />
        </label>

        <label>
          Refresh cadence (seconds, any value)
          <input type="number" min="1" step="1" bind:value={settingsDraft.refreshIntervalSeconds} />
        </label>

        <label>
          App theme
          <select bind:value={settingsDraft.themeMode}>
            <option value="dark">Dark</option>
            <option value="light">Light</option>
          </select>
        </label>

        <label class="toggle-row">
          <input type="checkbox" bind:checked={settingsDraft.compactNumbers} />
          Compact number format (K/M)
        </label>

        <label class="toggle-row">
          <input type="checkbox" bind:checked={settingsDraft.pulseCritical} />
          Pulse critical stripe
        </label>

        <label class="toggle-row">
          <input type="checkbox" bind:checked={settingsDraft.showOverview} />
          Show cluster overview panel
        </label>

        <label class="toggle-row">
          <input type="checkbox" bind:checked={settingsDraft.reduceMotion} />
          Reduce motion
        </label>

        <label class="toggle-row">
          <input type="checkbox" bind:checked={settingsDraft.sidebarCollapsed} />
          Start with left panel collapsed
        </label>

        <div class="settings-actions">
          <button class="ghost" on:click={() => (showSettings = false)}>Cancel</button>
          <button class="primary" on:click={saveSettings}>Save Settings</button>
        </div>
      </section>
    </div>
  {/if}

  <footer class="brand-footer">Designed by Himanshu Kholiya • Powered by Codex</footer>
</div>
