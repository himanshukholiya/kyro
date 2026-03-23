<script>
  export let clusterForm;
  export let securityProtocols = [];
  export let saslMechanisms = [];
  export let advancedSettingsPlaceholder = "";
  export let isSavingCluster = false;
  export let isTestingCluster = false;
  export let isUploadingTruststore = false;
  export let truststoreInputKey = 0;
  export let feedback = null;
  export let onClose = null;
  export let onSubmit = null;
  export let onTest = null;
  export let onAddBootstrapServer = null;
  export let onRemoveBootstrapServer = null;
  export let onUpdateBootstrapServer = null;
  export let onResetTruststore = null;
  export let onUploadTruststore = null;
  export let onClearFeedback = null;

  function clusterUsesSasl() {
    return clusterForm.security_protocol === "SASL_PLAINTEXT" || clusterForm.security_protocol === "SASL_SSL";
  }

  function clearFeedback() {
    onClearFeedback?.();
  }
</script>

<section class="cluster-page panel">
  <header class="cluster-page-head">
    <div>
      <p class="cluster-page-kicker">Cluster Setup</p>
      <h2>Add Kafka Cluster</h2>
      <p class="field-hint">
        Use the same security and truststore inputs you use in Kafka UI, but validate them before saving.
      </p>
    </div>

    <button class="ghost small" type="button" on:click={onClose}>
      Back To Dashboard
    </button>
  </header>

  {#if feedback}
    <div class={`status-panel ${feedback.kind === "success" ? "status-success" : "status-error"}`}>
      <strong>{feedback.message}</strong>
      {#if feedback.details}
        <div class="status-meta">
          {#if feedback.details.broker_count !== undefined}
            <span>Brokers: {feedback.details.broker_count}</span>
          {/if}
          {#if feedback.details.consumer_group_count !== undefined}
            <span>Consumer groups: {feedback.details.consumer_group_count}</span>
          {/if}
          {#if feedback.details.cluster_id}
            <span>Cluster ID: {feedback.details.cluster_id}</span>
          {/if}
        </div>
      {/if}
    </div>
  {/if}

  <form class="cluster-form cluster-form-page" on:submit|preventDefault={onSubmit}>
    <div class="cluster-form-block">
      <h3>Kafka Cluster</h3>
      <p class="field-hint">
        Configure a local or cloud Kafka cluster without hand-writing Java client properties.
      </p>
    </div>

    <label>
      Cluster name *
      <input bind:value={clusterForm.name} placeholder="prod-east" on:input={clearFeedback} />
      <span class="field-hint">
        This name will help you recognize the cluster in the interface.
      </span>
    </label>

    <label class="checkbox-field">
      <span class="checkbox-control">
        <input type="checkbox" bind:checked={clusterForm.read_only} on:change={clearFeedback} />
        <span>Read-only mode</span>
      </span>
      <span class="field-hint">
        Stored for compatibility with Kafka UI-style cluster configs.
      </span>
    </label>

    <div class="form-section">
      <div class="section-head">
        <div>
          <span class="section-title">Bootstrap Servers *</span>
          <p class="field-hint">Add one or more broker host and port pairs.</p>
        </div>
      </div>

      <div class="bootstrap-list">
        {#each clusterForm.bootstrap_servers as server, index}
          <div class="bootstrap-row">
            <input
              value={server.host}
              placeholder="broker.example.net"
              on:input={(event) => onUpdateBootstrapServer?.(index, "host", event.currentTarget.value)}
            />
            <input
              value={server.port}
              placeholder="9092"
              inputmode="numeric"
              on:input={(event) => onUpdateBootstrapServer?.(index, "port", event.currentTarget.value)}
            />
            <button
              type="button"
              class="ghost small bootstrap-remove"
              on:click={() => onRemoveBootstrapServer?.(index)}
              disabled={clusterForm.bootstrap_servers.length === 1}
              aria-label="Remove bootstrap server"
            >
              Remove
            </button>
          </div>
        {/each}
      </div>

      <button type="button" class="ghost small bootstrap-add" on:click={onAddBootstrapServer}>
        Add Bootstrap Server
      </button>
    </div>

    <div class="cluster-grid">
      <label>
        Security protocol
        <select bind:value={clusterForm.security_protocol} on:change={clearFeedback}>
          {#each securityProtocols as protocol}
            <option value={protocol}>{protocol}</option>
          {/each}
        </select>
      </label>

      <label>
        SASL mechanism
        <select bind:value={clusterForm.sasl_mechanism} disabled={!clusterUsesSasl()} on:change={clearFeedback}>
          {#each saslMechanisms as mechanism}
            <option value={mechanism}>{mechanism}</option>
          {/each}
        </select>
      </label>
    </div>

    {#if clusterUsesSasl()}
      <div class="cluster-grid">
        <label>
          SASL username
          <input bind:value={clusterForm.sasl_username} placeholder="service-account" on:input={clearFeedback} />
        </label>

        <label>
          SASL password
          <input
            type="password"
            bind:value={clusterForm.sasl_password}
            placeholder="Enter cluster password"
            on:input={clearFeedback}
          />
        </label>
      </div>
    {/if}

    <div class="form-section truststore-panel">
      <div class="section-head">
        <div>
          <span class="section-title">Truststore</span>
          <p class="field-hint">
            Upload a PKCS12 truststore or reference an existing file path like Kafka UI does.
          </p>
        </div>
        {#if clusterForm.truststore_location}
          <button type="button" class="ghost small" on:click={onResetTruststore}>
            Reset
          </button>
        {/if}
      </div>

      <label>
        Truststore location
        <input
          bind:value={clusterForm.truststore_location}
          placeholder="/etc/kafkaui/uploads/cluster-truststore.pkcs12"
          on:input={clearFeedback}
        />
      </label>

      <div class="upload-group">
        <span class="upload-label">Upload truststore</span>
        <span class="field-hint">
          Accepted formats: `.pkcs12`, `.p12`, `.pfx`, `.pem`, `.crt`, `.cer`
        </span>
        {#key truststoreInputKey}
          <input
            type="file"
            accept=".pkcs12,.p12,.pfx,.pem,.crt,.cer,.der"
            disabled={isUploadingTruststore}
            on:change={onUploadTruststore}
          />
        {/key}
        {#if isUploadingTruststore}
          <span class="field-hint">Uploading truststore...</span>
        {/if}
      </div>

      <label>
        Truststore password
        <input
          type="password"
          bind:value={clusterForm.truststore_password}
          placeholder="Required for PKCS12 truststores"
          on:input={clearFeedback}
        />
      </label>
    </div>

    <label>
      Advanced aiokafka settings (JSON)
      <textarea
        bind:value={clusterForm.client_settings}
        rows="4"
        placeholder={advancedSettingsPlaceholder}
        on:input={clearFeedback}
      ></textarea>
      <span class="field-hint">
        Compatible Java-style keys like `security.protocol`, `sasl.jaas.config`, and
        `ssl.truststore.location` are translated when possible.
      </span>
    </label>

    <div class="cluster-form-actions">
      <button
        class="ghost"
        type="button"
        on:click={onTest}
        disabled={isTestingCluster || isSavingCluster || isUploadingTruststore}
      >
        {isTestingCluster ? "Testing..." : "Test Connection"}
      </button>

      <button
        class="primary"
        type="submit"
        disabled={isSavingCluster || isTestingCluster || isUploadingTruststore}
      >
        {isSavingCluster ? "Saving..." : "Save Cluster"}
      </button>
    </div>
  </form>
</section>
