<script>
  import { onMount, onDestroy } from 'svelte';
  import { fmtBytes } from '../lib/fmt.js';
  import { base64ToUuid } from '../lib/uuid.js';
  import { api } from '../lib/api.js';

  let payloads = [];
  let loading = true;
  let error = '';
  let tierFilter = localStorage.getItem('pm-tier-filter') ?? '';
  // Label selector: { key: value }; a payload must carry all of them.
  let labelFilter = loadLabelFilter();
  let labelFilterInput = '';
  let labelFilterError = '';

  function loadLabelFilter() {
    try {
      const v = JSON.parse(localStorage.getItem('pm-label-filter') ?? '{}');
      return v && typeof v === 'object' && !Array.isArray(v) ? v : {};
    } catch { return {}; }
  }

  // "key=value" -> [key, value], or null. The server validates the key.
  function parseLabel(text) {
    const s = text.trim();
    const eq = s.indexOf('=');
    return eq > 0 ? [s.slice(0, eq).trim(), s.slice(eq + 1).trim()] : null;
  }

  function setLabelFilter(next) {
    labelFilter = next;
    localStorage.setItem('pm-label-filter', JSON.stringify(next));
    resetPagination();
    refresh();
  }

  function addLabelFilter(key, value) {
    if (labelFilter[key] === value) return;
    setLabelFilter({ ...labelFilter, [key]: value });
  }

  function submitLabelFilter() {
    const kv = parseLabel(labelFilterInput);
    if (!kv) { labelFilterError = 'Use key=value'; return; }
    labelFilterError = '';
    labelFilterInput = '';
    addLabelFilter(kv[0], kv[1]);
  }

  function removeLabelFilter(key) {
    const { [key]: _, ...rest } = labelFilter;
    setLabelFilter(rest);
  }

  const sortedEntries = (labels) => Object.entries(labels ?? {}).sort(([a], [b]) => a.localeCompare(b));

  // Label editing in the detail panel
  let labelInput = '';
  let labelMsg = '';
  let labelSaving = false;

  async function changeLabels(p, set, remove) {
    labelSaving = true;
    labelMsg = '';
    try {
      const res = await api.updateLabels(p.id.value, set, remove);
      // Show the result now rather than on the next poll.
      payloads = payloads.map((q) => (q.id?.value === p.id.value ? { ...q, labels: res?.labels ?? {} } : q));
      return true;
    } catch (e) {
      labelMsg = `Error: ${e.message}`;
      return false;
    } finally {
      labelSaving = false;
    }
  }

  async function submitLabel(p) {
    const kv = parseLabel(labelInput);
    if (!kv) { labelMsg = 'Error: use key=value'; return; }
    if (await changeLabels(p, { [kv[0]]: kv[1] }, [])) labelInput = '';
  }
  let interval;

  // Pagination
  let pageToken = '';       // current page cursor
  let nextPageToken = '';   // cursor for the next page (empty = last page)
  let pageHistory = [];     // stack of {token, offset} of previous pages for "Prev"
  let totalCount = 0;       // total matching filter

  // Detail panel
  let selectedId = null;
  let detailTab = 'snapshot';
  let snapshot = null;
  let lineage = null;
  let detailError = '';
  let detailLoading = false;

  // Metadata editing
  let metaCache = {};  // id -> { raw, schema, source }
  let metaRaw = '';
  let metaSchema = '';
  let metaSource = '';
  let metaSaving = false;
  let metaMsg = '';

  // Action state
  let actionBusy = {};  // id -> bool
  let actionMsg = {};   // id -> {ok, err}

  // Server clock reference — avoids browser/server clock skew in age display
  let serverNow = null;   // server time (ms) at last fetch
  let fetchedAt = null;   // browser Date.now() at last fetch

  // Sorting — client-side within the current page
  // Default: newest first (desc), matching server ORDER BY created_at_ms DESC
  let sortDir = 'desc'; // 'asc' | 'desc'

  function toggleAgeSort() {
    sortDir = sortDir === 'desc' ? 'asc' : 'desc';
  }

  $: sortedPayloads = sortDir === 'asc'
    ? [...payloads].sort((a, b) => parseInt(a.createdAtMs || '0') - parseInt(b.createdAtMs || '0'))
    : [...payloads].sort((a, b) => parseInt(b.createdAtMs || '0') - parseInt(a.createdAtMs || '0'));

  const TIERS = ['', 'TIER_GPU', 'TIER_RAM', 'TIER_DISK_HOT', 'TIER_DISK_COLD', 'TIER_OBJECT'];
  const TIER_LABELS = { '': 'All', TIER_GPU: 'GPU', TIER_RAM: 'RAM', TIER_DISK_HOT: 'Hot', TIER_DISK_COLD: 'Cold', TIER_OBJECT: 'Object' };
  const TIER_CLS   = { TIER_GPU: 'badge-gpu', TIER_RAM: 'badge-ram', TIER_DISK_HOT: 'badge-disk-hot', TIER_DISK_COLD: 'badge-disk-cold', TIER_OBJECT: 'badge-object' };
  // Ordered from fastest to slowest; used to derive spill/promote targets
  const TIER_ORDER = ['TIER_GPU', 'TIER_RAM', 'TIER_DISK_HOT', 'TIER_DISK_COLD', 'TIER_OBJECT'];

  function tierLabel(t) { return TIER_LABELS[t] ?? t?.replace('TIER_','') ?? '—'; }
  function tierClass(t) { return TIER_CLS[t] ?? 'badge-other'; }
  function tiersBelow(t) { const i = TIER_ORDER.indexOf(t); return i < 0 ? [] : TIER_ORDER.slice(i + 1); }
  function tiersAbove(t) { const i = TIER_ORDER.indexOf(t); return i < 0 ? [] : TIER_ORDER.slice(0, i); }

  function stateClass(s) {
    const m = { PAYLOAD_STATE_ACTIVE: 'active', PAYLOAD_STATE_ALLOCATED: 'allocated', PAYLOAD_STATE_DURABLE: 'durable',
                PAYLOAD_STATE_SPILLING: 'spilling', PAYLOAD_STATE_EVICTING: 'evicting', PAYLOAD_STATE_DELETING: 'deleting' };
    return 'badge-' + (m[s] ?? 'other');
  }
  function stateLabel(s) { return s?.replace('PAYLOAD_STATE_','') ?? '—'; }

  function fmtAge(ms) {
    if (!ms || ms === '0') return '—';
    const ts = parseInt(ms);
    if (isNaN(ts)) return '—';
    const now = serverNow != null ? serverNow + (Date.now() - fetchedAt) : Date.now();
    const diff = now - ts;
    if (diff < 0) return '—';
    const s = Math.floor(diff / 1000);
    if (s < 60) return `${s}s`;
    if (s < 3600) return `${Math.floor(s/60)}m`;
    if (s < 86400) return `${Math.floor(s/3600)}h`;
    return `${Math.floor(s/86400)}d`;
  }

  async function refresh() {
    try {
      error = '';
      const res = await api.listPayloads(tierFilter || undefined, 50, pageToken, labelFilter);
      payloads       = res?.payloads ?? [];
      totalCount     = res?.totalCount ?? 0;
      nextPageToken  = res?.nextPageToken ?? '';
      if (res?.serverNow) { serverNow = res.serverNow; fetchedAt = Date.now(); }
    } catch (e) {
      error = e.message;
    } finally {
      loading = false;
    }
  }

  // The catalog's page_token is an opaque cursor (the last row of the
  // previous page), so the row offset shown as "51–100 of N" is tracked here:
  // each page starts where the one before it ended, counting the rows that
  // page actually held rather than assuming every page was full.
  let pageOffset = 0;

  function goNextPage() {
    pageHistory = [...pageHistory, { token: pageToken, offset: pageOffset }];
    pageOffset += payloads.length;
    pageToken = nextPageToken;
    refresh();
  }

  function goPrevPage() {
    const prev = pageHistory[pageHistory.length - 1];
    pageToken = prev.token;
    pageOffset = prev.offset;
    pageHistory = pageHistory.slice(0, -1);
    refresh();
  }

  function resetPagination() {
    pageToken = '';
    nextPageToken = '';
    pageHistory = [];
    pageOffset = 0;
  }

  onMount(() => { refresh(); interval = setInterval(refresh, 5000); });
  onDestroy(() => clearInterval(interval));

  async function selectPayload(id) {
    if (selectedId === id) { selectedId = null; return; }
    selectedId = id;
    detailTab = 'snapshot';
    labelInput = '';
    labelMsg = '';
    snapshot = null; lineage = null;
    detailError = '';
    await loadDetailTab('snapshot');
  }

  async function loadDetailTab(tab) {
    detailTab = tab;
    detailError = '';
    detailLoading = true;
    try {
      if (tab === 'snapshot') {
        snapshot = await api.snapshot(selectedId);
      } else if (tab === 'lineage') {
        lineage = await api.lineage(selectedId, false, 10);
      } else if (tab === 'metadata') {
        // No GET metadata endpoint — restore cached draft or start empty
        const cached = metaCache[selectedId];
        metaRaw    = cached?.raw    ?? '';
        metaSchema = cached?.schema ?? '';
        metaSource = cached?.source ?? '';
        metaMsg = '';
      }
    } catch (e) {
      detailError = e.message;
    } finally {
      detailLoading = false;
    }
  }

  function updateMetaCache(id) {
    metaCache = { ...metaCache, [id]: { raw: metaRaw, schema: metaSchema, source: metaSource } };
  }

  async function saveMetadata(id) {
    metaSaving = true; metaMsg = '';
    try {
      await api.updateMetadata(id, metaRaw, metaSchema);
      metaMsg = 'Saved';
    } catch (e) {
      metaMsg = 'Error: ' + e.message;
    } finally {
      metaSaving = false;
    }
  }

  async function appendEvent(id) {
    metaSaving = true; metaMsg = '';
    try {
      await api.appendMetadataEvent(id, metaRaw, metaSource);
      metaMsg = 'Event appended';
    } catch (e) {
      metaMsg = 'Error: ' + e.message;
    } finally {
      metaSaving = false;
    }
  }

  function busy(id) { return !!actionBusy[id]; }

  async function runAction(id, fn, label) {
    actionBusy = { ...actionBusy, [id]: true };
    actionMsg = { ...actionMsg, [id]: null };
    try {
      await fn();
      actionMsg = { ...actionMsg, [id]: { ok: label + ' done' } };
      await refresh();
      if (selectedId === id && detailTab === 'snapshot') {
        await loadDetailTab('snapshot');
      }
    } catch (e) {
      actionMsg = { ...actionMsg, [id]: { err: e.message } };
    } finally {
      actionBusy = { ...actionBusy, [id]: false };
    }
  }

  function handleDelete(p) {
    const uuid = base64ToUuid(p.id.value);
    if (!confirm(`Delete payload ${uuid}?\nThis is irreversible.`)) return;
    runAction(p.id.value, () => api.deletePayload(p.id.value, true), 'Delete');
  }

  function handleSpill(p, targetTier) {
    runAction(p.id.value, () => api.spill([p.id.value], targetTier), 'Spill');
  }

  function handlePromote(p, tier) {
    runAction(p.id.value, () => api.promote(p.id.value, tier), 'Promote');
  }

  function handlePin(p) {
    runAction(p.id.value, () => api.pin(p.id.value, 0), 'Pin');
  }

  function handleUnpin(p) {
    runAction(p.id.value, () => api.unpin(p.id.value), 'Unpin');
  }

  function handlePrefetch(p) {
    runAction(p.id.value, () => api.prefetch(p.id.value, 'TIER_RAM'), 'Prefetch');
  }

  // Hands a fetched payload to the browser as a file download.
  function saveBlob(blob, filename) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    // Revoked a little later: the click only queues the download.
    setTimeout(() => URL.revokeObjectURL(url), 10_000);
  }

  // Not runAction: a download changes nothing, so there is no list to reload
  // and no "done" to report; the browser shows the file.
  async function handleDownload(p) {
    const id = p.id.value;
    actionBusy = { ...actionBusy, [id]: true };
    actionMsg = { ...actionMsg, [id]: null };
    try {
      const { blob, filename } = await api.download(id);
      saveBlob(blob, filename || `payload-${base64ToUuid(id)}.bin`);
    } catch (e) {
      actionMsg = { ...actionMsg, [id]: { err: e.message } };
    } finally {
      actionBusy = { ...actionBusy, [id]: false };
    }
  }

  function fmtPlacement(snap) {
    if (!snap?.payloadDescriptor) return null;
    const pd = snap.payloadDescriptor;
    if (pd.disk) return { tier: 'DISK', info: `Path: ${pd.disk.path}\nOffset: ${pd.disk.offsetBytes} B\nLength: ${fmtBytes(pd.disk.lengthBytes)}` };
    if (pd.ram)  return { tier: 'RAM',  info: `SHM: ${pd.ram.shmName}\nLength: ${fmtBytes(pd.ram.lengthBytes)}` };
    if (pd.gpu)  return { tier: 'GPU',  info: `Device: ${pd.gpu.deviceId ?? 0}\nLength: ${fmtBytes(pd.gpu.lengthBytes)}` };
    return null;
  }
</script>

<div class="page">
  <div class="page-header">
    <h2>Payloads</h2>
    <div class="header-right">
      <div class="tier-tabs">
        {#each TIERS as t}
          <button
            class="tier-tab"
            class:active={tierFilter === t}
            on:click={() => { tierFilter = t; localStorage.setItem('pm-tier-filter', t); resetPagination(); refresh(); }}
          >{TIER_LABELS[t]}</button>
        {/each}
      </div>
      <button on:click={refresh} title="Refresh">↺</button>
    </div>
  </div>

  <div class="label-filter-bar">
    <form class="label-filter-form" on:submit|preventDefault={submitLabelFilter}>
      <input class="label-filter-input" bind:value={labelFilterInput} placeholder="Filter by label: key=value"
        aria-label="Filter by label" />
      <button type="submit">Add</button>
    </form>
    {#each sortedEntries(labelFilter) as [k, v] (k)}
      <span class="label-chip filter-chip" data-testid="label-filter-chip">
        {k}={v}
        <button class="chip-x" title="Remove filter {k}={v}" aria-label="Remove filter {k}={v}"
          on:click={() => removeLabelFilter(k)}>×</button>
      </span>
    {/each}
    {#if Object.keys(labelFilter).length > 1}
      <button class="link-btn" on:click={() => setLabelFilter({})}>Clear</button>
    {/if}
    {#if labelFilterError}<span class="error-msg">{labelFilterError}</span>{/if}
  </div>

  {#if error}<p class="error-msg">{error}</p>{/if}

  {#if loading && payloads.length === 0}
    <p class="muted">Loading…</p>
  {:else if payloads.length === 0}
    <p class="muted">No payloads found.</p>
  {:else}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>UUID</th>
            <th>Tier</th>
            <th>State</th>
            <th>Size</th>
            <th class="sortable-th" on:click={toggleAgeSort}>
              Age {sortDir === 'desc' ? '↓' : '↑'}
            </th>
            <th>Leases</th>
            <th>Labels</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody>
          {#each sortedPayloads as p (p.id?.value)}
            {@const uuid = base64ToUuid(p.id?.value ?? '')}
            {@const pinned = p.noEvict || p.pinned}
            <tr
              class="payload-row"
              class:selected={selectedId === p.id?.value}
              on:click={() => selectPayload(p.id?.value)}
            >
              <td class="mono uuid-cell" title={uuid}>{uuid}</td>
              <td><span class="badge {tierClass(p.tier)}">{tierLabel(p.tier)}</span></td>
              <td><span class="badge {stateClass(p.state)}">{stateLabel(p.state)}</span></td>
              <td>{fmtBytes(p.sizeBytes)}</td>
              <td class="muted">{fmtAge(p.createdAtMs)}</td>
              <td class="muted">{p.activeLeaseCount ?? 0}</td>
              <td class="labels-cell" on:click|stopPropagation>
                {#each sortedEntries(p.labels) as [k, v] (k)}
                  <button class="label-chip" title="Show only {k}={v}" on:click={() => addLabelFilter(k, v)}>{k}={v}</button>
                {/each}
              </td>
              <td class="actions-cell" on:click|stopPropagation>
                <!-- Download -->
                <button class="action-btn" data-action="download"
                  title={p.tier === 'TIER_GPU' ? 'Download (GPU memory cannot be read: spill it to RAM or disk first)' : 'Download'}
                  disabled={busy(p.id?.value)} on:click={() => handleDownload(p)}>↓</button>
                <!-- Spill to any tier below -->
                {#each tiersBelow(p.tier) as t}
                  <button class="action-btn" title="Spill to {tierLabel(t)}"
                    disabled={busy(p.id?.value)} on:click={() => handleSpill(p, t)}>⬇{tierLabel(t)}</button>
                {/each}
                <!-- Promote to any tier above -->
                {#each tiersAbove(p.tier) as t}
                  <button class="action-btn" title="Promote to {tierLabel(t)}"
                    disabled={busy(p.id?.value)} on:click={() => handlePromote(p, t)}>⬆{tierLabel(t)}</button>
                {/each}
                <!-- Prefetch -->
                <button class="action-btn" title="Prefetch to RAM"
                  disabled={busy(p.id?.value)} on:click={() => handlePrefetch(p)}>⟳</button>
                <!-- Pin / Unpin -->
                {#if pinned}
                  <button class="action-btn active" title="Unpin"
                    disabled={busy(p.id?.value)} on:click={() => handleUnpin(p)}>📌</button>
                {:else}
                  <button class="action-btn" title="Pin"
                    disabled={busy(p.id?.value)} on:click={() => handlePin(p)}>📌</button>
                {/if}
                <!-- Delete -->
                <button class="action-btn danger" title="Delete"
                  disabled={busy(p.id?.value)} on:click={() => handleDelete(p)}>✕</button>

                {#if actionMsg[p.id?.value]}
                  {#if actionMsg[p.id?.value].ok}
                    <span class="action-status ok">{actionMsg[p.id?.value].ok}</span>
                  {:else}
                    <span class="action-status err">{actionMsg[p.id?.value].err}</span>
                  {/if}
                {/if}
              </td>
            </tr>

            <!-- Detail row -->
            {#if selectedId === p.id?.value}
              <tr class="detail-row">
                <td colspan="8">
                  <div class="detail-panel">
                    <div class="detail-tabs">
                      {#each ['snapshot','lineage','metadata','labels'] as tab}
                        <button
                          class="detail-tab"
                          class:active={detailTab === tab}
                          on:click={() => loadDetailTab(tab)}
                        >{tab}</button>
                      {/each}
                    </div>

                    {#if detailLoading}<p class="muted">Loading…</p>
                    {:else if detailError}<p class="error-msg">{detailError}</p>
                    {:else if detailTab === 'snapshot'}
                      {@const placement = fmtPlacement(snapshot)}
                      <div class="snapshot-content">
                        <div class="kv-group">
                          <div class="kv"><span class="kk">Payload ID</span><span class="kv-val mono">{uuid}</span></div>
                          <div class="kv"><span class="kk">Current Tier</span>
                            <span class="badge {tierClass(snapshot?.payloadDescriptor?.tier)}">{tierLabel(snapshot?.payloadDescriptor?.tier)}</span>
                          </div>
                          <div class="kv"><span class="kk">State</span>
                            <span class="badge {stateClass(p.state)}">{stateLabel(p.state)}</span>
                          </div>
                          <div class="kv"><span class="kk">Size</span><span class="kv-val">{fmtBytes(p.sizeBytes)}</span></div>
                          <div class="kv"><span class="kk">Active Leases</span><span class="kv-val">{p.activeLeaseCount ?? 0}</span></div>
                          <div class="kv"><span class="kk">Pinned</span><span class="kv-val">{pinned ? 'Yes' : 'No'}</span></div>
                          <div class="kv"><span class="kk">Created</span><span class="kv-val">{p.createdAtMs && p.createdAtMs !== '0' ? new Date(parseInt(p.createdAtMs)).toLocaleString() : '—'}</span></div>
                        </div>
                        {#if placement}
                          <div class="placement-box">
                            <div class="form-title">Placement ({placement.tier})</div>
                            <pre class="placement-pre">{placement.info}</pre>
                          </div>
                        {/if}
                      </div>

                    {:else if detailTab === 'lineage'}
                      {#if !lineage?.edges || lineage.edges.length === 0}
                        <p class="muted">No lineage edges.</p>
                      {:else}
                        <table>
                          <thead><tr><th>Parent ID</th><th>Operation</th><th>Role</th></tr></thead>
                          <tbody>
                            {#each lineage.edges as e}
                              <tr>
                                <td class="mono">{e.parentId?.value ? base64ToUuid(e.parentId.value) : '—'}</td>
                                <td>{e.operation ?? '—'}</td>
                                <td>{e.role ?? '—'}</td>
                              </tr>
                            {/each}
                          </tbody>
                        </table>
                      {/if}

                    {:else if detailTab === 'labels'}
                      <div class="labels-editor">
                        <div class="labels-list">
                          {#each sortedEntries(p.labels) as [k, v] (k)}
                            <span class="label-chip">
                              {k}={v}
                              <button class="chip-x" title="Remove label {k}" aria-label="Remove label {k}"
                                disabled={labelSaving} on:click={() => changeLabels(p, {}, [k])}>×</button>
                            </span>
                          {:else}
                            <span class="muted">No labels.</span>
                          {/each}
                        </div>
                        <form class="label-add-form" on:submit|preventDefault={() => submitLabel(p)}>
                          <input bind:value={labelInput} placeholder="key=value" aria-label="New label" />
                          <button class="btn-primary" type="submit" disabled={labelSaving}>Set label</button>
                        </form>
                        {#if labelMsg}<span class="error-msg">{labelMsg}</span>{/if}
                      </div>
                    {:else if detailTab === 'metadata'}
                      <div class="meta-editor">
                        <div class="meta-row">
                          <div class="meta-col">
                            <label class="field-label" for="meta-raw">Data (raw text / JSON)</label>
                            <textarea id="meta-raw" bind:value={metaRaw} rows="5" style="width:100%;resize:vertical;font-family:monospace;font-size:12px" placeholder="JSON payload data" on:input={() => updateMetaCache(p.id?.value)}></textarea>
                          </div>
                          <div class="meta-col meta-col-sm">
                            <label class="field-label" for="meta-schema">Schema (optional)</label>
                            <input id="meta-schema" bind:value={metaSchema} placeholder="schema" style="width:100%" />
                            <label class="field-label" style="margin-top:0.5rem" for="meta-source">Source (for event)</label>
                            <input id="meta-source" bind:value={metaSource} placeholder="source" style="width:100%" />
                          </div>
                        </div>
                        <div class="meta-actions">
                          <button class="btn-primary" disabled={metaSaving} on:click={() => saveMetadata(p.id?.value)}>Update Metadata</button>
                          <button disabled={metaSaving} on:click={() => appendEvent(p.id?.value)}>Append Event</button>
                          {#if metaMsg}<span class="{metaMsg.startsWith('Error') ? 'error-msg' : 'success-msg'}" style="margin-left:0.5rem">{metaMsg}</span>{/if}
                        </div>
                      </div>
                    {/if}
                  </div>
                </td>
              </tr>
            {/if}
          {/each}
        </tbody>
      </table>
    </div>

    <div class="pagination-bar">
      <p class="muted count-line">
        {#if totalCount > 0}
          {pageOffset + 1}–{pageOffset + payloads.length} of {totalCount} payload{totalCount === 1 ? '' : 's'}
        {:else}
          0 payloads
        {/if}
      </p>
      <div class="page-btns">
        <button class="page-btn" disabled={pageHistory.length === 0} on:click={goPrevPage}>← Prev</button>
        <button class="page-btn" disabled={!nextPageToken} on:click={goNextPage}>Next →</button>
      </div>
    </div>
  {/if}
</div>

<style>
  .page { max-width: 100%; }

  .page-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 1rem;
    gap: 0.75rem;
    flex-wrap: wrap;
  }
  .page-header h2 { margin: 0; font-size: 16px; font-weight: 700; }

  .header-right { display: flex; align-items: center; gap: 0.5rem; }

  .tier-tabs { display: flex; gap: 2px; }
  .tier-tab {
    padding: 0.25rem 0.6rem;
    font-size: 12px;
    border-radius: 4px;
    background: transparent;
    border: 1px solid var(--buttonBorder);
    color: var(--muted);
    cursor: pointer;
    transition: all 0.1s;
  }
  .tier-tab:hover { color: var(--text); background: var(--button); }
  .tier-tab.active { background: var(--accent); color: #fff; border-color: var(--accent); }

  .table-wrap {
    overflow-x: auto;
    border-radius: 8px;
    border: 1px solid var(--border);
  }

  .sortable-th {
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  .sortable-th:hover { color: var(--accent); }

  .payload-row { cursor: pointer; }
  .payload-row.selected td { background: color-mix(in srgb, var(--accent) 6%, transparent) !important; }

  .uuid-cell {
    font-size: 11.5px;
    max-width: 220px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .mono { font-family: 'JetBrains Mono', 'Fira Code', ui-monospace, monospace; }

  .actions-cell {
    display: flex;
    align-items: center;
    gap: 2px;
    white-space: nowrap;
  }

  .action-btn {
    background: transparent;
    border: 1px solid transparent;
    padding: 0.1rem 0.35rem;
    font-size: 13px;
    border-radius: 4px;
    cursor: pointer;
    color: var(--muted);
    transition: all 0.1s;
    text-decoration: none;
    display: inline-flex;
    align-items: center;
  }
  .action-btn:hover { background: var(--button); border-color: var(--buttonBorder); color: var(--text); }
  .action-btn:disabled { opacity: 0.3; cursor: default; }
  .action-btn.danger:hover { color: var(--danger); border-color: var(--danger); background: color-mix(in srgb, var(--danger) 10%, transparent); }
  .action-btn.active { color: var(--accent); }

  .action-status { font-size: 11px; padding-left: 0.25rem; }
  .action-status.ok { color: var(--success); }
  .action-status.err { color: var(--danger); }

  .detail-row td { padding: 0; background: color-mix(in srgb, var(--accent) 3%, transparent) !important; }
  .detail-panel {
    padding: 1rem 1.25rem;
    border-top: 1px solid var(--border);
  }

  .detail-tabs {
    display: flex;
    gap: 4px;
    margin-bottom: 0.75rem;
  }
  .detail-tab {
    padding: 0.25rem 0.7rem;
    font-size: 12px;
    border-radius: 4px;
    background: transparent;
    border: 1px solid var(--buttonBorder);
    color: var(--muted);
    cursor: pointer;
    text-transform: capitalize;
  }
  .detail-tab.active { background: var(--accent); color: #fff; border-color: var(--accent); }

  .snapshot-content { display: flex; gap: 1.5rem; flex-wrap: wrap; }

  .kv-group { display: flex; flex-direction: column; gap: 0.35rem; min-width: 240px; }
  .kv { display: flex; align-items: center; gap: 0.5rem; font-size: 12.5px; }
  .kk { color: var(--muted); font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; min-width: 110px; }
  .kv-val { font-weight: 500; }

  .placement-box { min-width: 220px; }
  .form-title { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); margin-bottom: 0.4rem; }
  .placement-pre {
    background: var(--button);
    border: 1px solid var(--buttonBorder);
    border-radius: 4px;
    padding: 0.5rem 0.75rem;
    font-size: 12px;
    font-family: ui-monospace, monospace;
    margin: 0;
    white-space: pre-wrap;
    word-break: break-all;
  }

  .meta-editor { display: flex; flex-direction: column; gap: 0.75rem; max-width: 700px; }
  .meta-row { display: flex; gap: 1rem; }
  .meta-col { flex: 1; display: flex; flex-direction: column; }
  .meta-col-sm { flex: 0 0 180px; }
  .field-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); margin-bottom: 0.3rem; }
  .meta-actions { display: flex; align-items: center; gap: 0.4rem; }

  .label-filter-bar { display: flex; align-items: center; flex-wrap: wrap; gap: 0.4rem; margin-bottom: 0.6rem; }
  .label-filter-form, .label-add-form { display: flex; gap: 0.3rem; }
  .label-filter-input { width: 220px; }
  .labels-cell { display: flex; flex-wrap: wrap; gap: 3px; max-width: 280px; }
  .label-chip {
    display: inline-flex; align-items: center; gap: 0.25rem;
    padding: 1px 7px; border-radius: 10px; font-size: 11px; line-height: 1.6;
    font-family: 'JetBrains Mono', 'Fira Code', ui-monospace, monospace;
    background: color-mix(in srgb, var(--accent) 12%, transparent);
    color: var(--text); border: 1px solid color-mix(in srgb, var(--accent) 30%, transparent);
  }
  button.label-chip { cursor: pointer; }
  button.label-chip:hover { border-color: var(--accent); }
  .filter-chip { background: var(--accent); color: #fff; border-color: var(--accent); }
  .chip-x { border: none; background: none; padding: 0 0 0 2px; color: inherit; cursor: pointer; font-size: 13px; line-height: 1; }
  .chip-x:disabled { opacity: 0.4; cursor: default; }
  .link-btn { border: none; background: none; color: var(--accent); cursor: pointer; font-size: 12px; padding: 0; }
  .labels-editor { display: flex; flex-direction: column; gap: 0.6rem; max-width: 700px; }
  .labels-list { display: flex; flex-wrap: wrap; gap: 0.35rem; }

  .pagination-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-top: 0.5rem;
    gap: 0.5rem;
  }
  .count-line { font-size: 12px; margin: 0; }
  .page-btns { display: flex; gap: 4px; }
  .page-btn {
    padding: 0.2rem 0.6rem;
    font-size: 12px;
    border-radius: 4px;
    background: transparent;
    border: 1px solid var(--buttonBorder);
    color: var(--muted);
    cursor: pointer;
  }
  .page-btn:hover:not(:disabled) { color: var(--text); background: var(--button); }
  .page-btn:disabled { opacity: 0.3; cursor: default; }
</style>
