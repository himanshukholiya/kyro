<script>
  import { onDestroy, onMount } from "svelte";
  import { flip } from "svelte/animate";
  import { fade, slide } from "svelte/transition";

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

  let clusters = [];
  let activeCluster = "";
  let autoMode = false;
  let lastUpdated = null;
  let topics = [];
  let expandedTopic = null;
  let partitionCache = {};

  let isLoadingSnapshot = false;
  let isSavingCluster = false;
  let isLoadingPartition = false;
  let showAddCluster = false;
  let refreshError = "";
  let showSettings = false;

  let referenceMaxLag = 0;
  let timestampPulse = false;
  let refreshFlash = false;
  let recentlyUpdatedTopics = {};
  let previousLagByTopic = {};

  let appSettings = { ...DEFAULT_SETTINGS };
  let settingsDraft = { ...DEFAULT_SETTINGS };

  let clusterForm = {
    name: "",
    bootstrap_servers: "",
    client_settings: ""
  };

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
    const response = await fetch(path, {
      headers: {
        "Content-Type": "application/json"
      },
      ...options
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

  async function submitCluster() {
    if (!clusterForm.name.trim() || !clusterForm.bootstrap_servers.trim()) {
      refreshError = "Cluster name and bootstrap servers are required.";
      return;
    }

    let parsedSettings = {};
    if (clusterForm.client_settings.trim()) {
      try {
        parsedSettings = JSON.parse(clusterForm.client_settings);
      } catch {
        refreshError = "Client settings must be valid JSON.";
        return;
      }
    }

    isSavingCluster = true;
    refreshError = "";

    try {
      await api("/api/clusters", {
        method: "POST",
        body: JSON.stringify({
          name: clusterForm.name.trim(),
          bootstrap_servers: clusterForm.bootstrap_servers.trim(),
          client_settings: parsedSettings
        })
      });

      clusterForm = {
        name: "",
        bootstrap_servers: "",
        client_settings: ""
      };
      showAddCluster = false;

      await loadClusters();
      referenceMaxLag = 0;
      await fetchSnapshot(true);
    } catch (error) {
      refreshError = error.message;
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
            aria-label={showAddCluster ? "Close add cluster form" : "Open add cluster form"}
            title={showAddCluster ? "Close add cluster form" : "Open add cluster form"}
            on:click={() => (showAddCluster = !showAddCluster)}
          >
            {showAddCluster ? "Close" : "Add Cluster"}
          </button>
        </div>
      </div>

      {#if showAddCluster}
        <form
          class="cluster-form"
          transition:slide={{ duration: appSettings.reduceMotion ? 0 : 180 }}
          on:submit|preventDefault={submitCluster}
        >
          <label>
            Name
            <input bind:value={clusterForm.name} placeholder="prod-east" />
          </label>

          <label>
            Bootstrap servers
            <input
              bind:value={clusterForm.bootstrap_servers}
              placeholder="broker-1:9092,broker-2:9092"
            />
          </label>

          <label>
            Client settings (JSON)
            <textarea
              bind:value={clusterForm.client_settings}
              rows="3"
              placeholder="security_protocol: SASL_SSL"
            ></textarea>
          </label>

          <button class="primary small" type="submit" disabled={isSavingCluster}>
            {isSavingCluster ? "Saving..." : "Save Cluster"}
          </button>
        </form>
      {/if}

      <button class="primary small demo-btn" on:click={addDemoCluster} disabled={isSavingCluster}>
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
            </button>
          {/each}
        {/if}
      </div>
    </div>
  </aside>

  <main class="content-wrap">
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
