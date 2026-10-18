use axum::response::Html;

pub const DASHBOARD_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ForgeQueue Console</title>
    <style>
        :root {
            --bg-primary: #0d1117;
            --bg-secondary: #161b22;
            --bg-tertiary: #21262d;
            --border: #30363d;
            --text-primary: #f0f6fc;
            --text-secondary: #8b949e;
            --accent: #58a6ff;
            --accent-green: #3fb950;
            --accent-orange: #d29922;
            --accent-purple: #bc8cff;
            --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
            --font-sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
        }

        * { box-sizing: border-box; margin: 0; padding: 0; }
        body {
            background-color: var(--bg-primary);
            color: var(--text-primary);
            font-family: var(--font-sans);
            line-height: 1.5;
            padding: 24px;
        }

        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding-bottom: 20px;
            border-bottom: 1px solid var(--border);
            margin-bottom: 24px;
        }

        .brand {
            display: flex;
            align-items: center;
            gap: 12px;
        }

        .logo-icon {
            background: linear-gradient(135deg, #f78166 0%, #d29922 100%);
            width: 38px;
            height: 38px;
            border-radius: 8px;
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 800;
            font-size: 20px;
            color: #fff;
        }

        .brand h1 { font-size: 20px; font-weight: 700; letter-spacing: -0.5px; }
        .brand p { font-size: 13px; color: var(--text-secondary); }

        .status-badge {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 4px 12px;
            background: rgba(63, 185, 80, 0.15);
            color: var(--accent-green);
            border: 1px solid rgba(63, 185, 80, 0.4);
            border-radius: 20px;
            font-size: 12px;
            font-weight: 600;
        }

        .status-dot {
            width: 8px;
            height: 8px;
            background-color: var(--accent-green);
            border-radius: 50%;
            box-shadow: 0 0 8px var(--accent-green);
        }

        .stats-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 16px;
            margin-bottom: 24px;
        }

        .stat-card {
            background: var(--bg-secondary);
            border: 1px solid var(--border);
            border-radius: 8px;
            padding: 16px;
        }

        .stat-label {
            font-size: 12px;
            color: var(--text-secondary);
            text-transform: uppercase;
            font-weight: 600;
            letter-spacing: 0.5px;
        }

        .stat-value {
            font-size: 28px;
            font-weight: 700;
            margin-top: 4px;
            color: var(--text-primary);
            font-family: var(--font-mono);
        }

        .main-layout {
            display: grid;
            grid-template-columns: 340px 1fr;
            gap: 24px;
        }

        @media (max-width: 900px) {
            .main-layout { grid-template-columns: 1fr; }
        }

        .sidebar {
            display: flex;
            flex-direction: column;
            gap: 20px;
        }

        .card {
            background: var(--bg-secondary);
            border: 1px solid var(--border);
            border-radius: 8px;
            padding: 20px;
        }

        .card-header {
            font-size: 15px;
            font-weight: 600;
            margin-bottom: 16px;
            display: flex;
            justify-content: space-between;
            align-items: center;
        }

        label {
            display: block;
            font-size: 12px;
            font-weight: 600;
            color: var(--text-secondary);
            margin-bottom: 6px;
        }

        input, select, textarea {
            width: 100%;
            background: var(--bg-tertiary);
            border: 1px solid var(--border);
            color: var(--text-primary);
            padding: 8px 12px;
            border-radius: 6px;
            font-size: 13px;
            font-family: inherit;
            margin-bottom: 12px;
            outline: none;
            transition: border-color 0.2s;
        }

        input:focus, select:focus, textarea:focus {
            border-color: var(--accent);
        }

        button {
            width: 100%;
            background: #238636;
            color: #ffffff;
            border: 1px solid rgba(240, 246, 252, 0.1);
            padding: 8px 16px;
            border-radius: 6px;
            font-size: 13px;
            font-weight: 600;
            cursor: pointer;
            transition: background 0.2s;
        }

        button:hover { background: #2ea043; }
        button.secondary {
            background: var(--bg-tertiary);
            border-color: var(--border);
            color: var(--text-primary);
            width: auto;
            padding: 6px 12px;
        }
        button.secondary:hover { background: #30363d; }

        .topics-table-wrapper {
            overflow-x: auto;
        }

        table {
            width: 100%;
            border-collapse: collapse;
            font-size: 13px;
            text-align: left;
        }

        th {
            background: var(--bg-tertiary);
            color: var(--text-secondary);
            font-weight: 600;
            padding: 10px 14px;
            border-bottom: 1px solid var(--border);
        }

        td {
            padding: 12px 14px;
            border-bottom: 1px solid var(--border);
        }

        tr:hover td {
            background: rgba(255, 255, 255, 0.02);
        }

        .badge {
            display: inline-block;
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 11px;
            font-family: var(--font-mono);
            font-weight: 600;
            background: rgba(88, 166, 255, 0.15);
            color: var(--accent);
            border: 1px solid rgba(88, 166, 255, 0.3);
        }

        .empty-state {
            padding: 40px;
            text-align: center;
            color: var(--text-secondary);
            font-size: 13px;
        }

        .mono {
            font-family: var(--font-mono);
            font-size: 12px;
        }

        .toast {
            position: fixed;
            bottom: 24px;
            right: 24px;
            background: #238636;
            color: #fff;
            padding: 12px 20px;
            border-radius: 6px;
            font-size: 13px;
            font-weight: 600;
            display: none;
            box-shadow: 0 4px 12px rgba(0,0,0,0.4);
            z-index: 1000;
        }

        .toast.error { background: #da3633; }
    </style>
</head>
<body>
    <header>
        <div class="brand">
            <div class="logo-icon">F</div>
            <div>
                <h1>ForgeQueue Console</h1>
            </div>
        </div>
        <div class="status-badge">
            <span class="status-dot"></span>
            Broker Online &bull; v0.1.0
        </div>
    </header>

    <div class="stats-grid">
        <div class="stat-card">
            <div class="stat-label">Total Topics</div>
            <div class="stat-value" id="stat-topics">-</div>
        </div>
        <div class="stat-card">
            <div class="stat-label">Active Partitions</div>
            <div class="stat-value" id="stat-partitions">-</div>
        </div>
        <div class="stat-card">
            <div class="stat-label">Consumer Offsets</div>
            <div class="stat-value" id="stat-offsets">-</div>
        </div>
        <div class="stat-card">
            <div class="stat-label">Broker Mode</div>
            <div class="stat-value" style="font-size: 20px; color: var(--accent);">Append-Only Log</div>
        </div>
    </div>

    <div class="main-layout">
        <!-- Sidebar Controls -->
        <div class="sidebar">
            <!-- Create Topic -->
            <div class="card">
                <div class="card-header">Create Topic</div>
                <form id="create-topic-form">
                    <label>Topic Name</label>
                    <input type="text" id="topic-name" placeholder="e.g. orders, user-events" required pattern="[a-zA-Z0-9_\-]+">
                    <label>Partitions</label>
                    <input type="number" id="topic-partitions" value="3" min="1" max="64" required>
                    <button type="submit">Create Topic</button>
                </form>
            </div>

            <!-- Publish Message -->
            <div class="card">
                <div class="card-header">Produce Message</div>
                <form id="publish-form">
                    <label>Target Topic</label>
                    <select id="pub-topic" required>
                        <option value="">Select Topic...</option>
                    </select>
                    <label>Partition (Optional)</label>
                    <input type="number" id="pub-partition" placeholder="Auto (Round-robin / Key hash)" min="0">
                    <label>Message Key (Optional)</label>
                    <input type="text" id="pub-key" placeholder="e.g. order-id-998">
                    <label>Payload</label>
                    <textarea id="pub-payload" rows="3" placeholder='{"status": "processed", "amount": 99.95}' required></textarea>
                    <button type="submit">Publish Record</button>
                </form>
            </div>
        </div>

        <!-- Main Content -->
        <div style="display: flex; flex-direction: column; gap: 24px;">
            <!-- Topics List -->
            <div class="card">
                <div class="card-header">
                    <span>Topics & Partitions</span>
                    <button class="secondary" onclick="loadTopics()">Refresh</button>
                </div>
                <div class="topics-table-wrapper">
                    <table>
                        <thead>
                            <tr>
                                <th>Topic</th>
                                <th>Partitions</th>
                                <th>Earliest Offset</th>
                                <th>Latest Offset</th>
                                <th>Segments</th>
                                <th>Inspect</th>
                            </tr>
                        </thead>
                        <tbody id="topics-tbody">
                            <tr><td colspan="6" class="empty-state">Loading topics...</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>

            <!-- Message Inspector -->
            <div class="card" id="messages-card">
                <div class="card-header">
                    <span id="inspector-title">Partition Messages Inspector</span>
                    <div style="display: flex; gap: 8px;">
                        <button class="secondary" onclick="refreshMessages()">Poll New</button>
                    </div>
                </div>
                <div class="topics-table-wrapper">
                    <table>
                        <thead>
                            <tr>
                                <th>Offset</th>
                                <th>Partition</th>
                                <th>Timestamp</th>
                                <th>Key</th>
                                <th>Payload</th>
                            </tr>
                        </thead>
                        <tbody id="messages-tbody">
                            <tr><td colspan="5" class="empty-state">Select a topic above to view stored records</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>
        </div>
    </div>

    <div id="toast" class="toast">Action completed successfully</div>

    <script>
        let currentInspectTopic = null;
        let currentInspectPartition = 0;

        function showToast(msg, isError = false) {
            const toast = document.getElementById('toast');
            toast.textContent = msg;
            toast.className = isError ? 'toast error' : 'toast';
            toast.style.display = 'block';
            setTimeout(() => { toast.style.display = 'none'; }, 3000);
        }

        async function loadMetrics() {
            try {
                const res = await fetch('/metrics');
                if (res.ok) {
                    const data = await res.json();
                    document.getElementById('stat-topics').textContent = data.topic_count;
                    document.getElementById('stat-offsets').textContent = data.consumer_offset_count;
                }
            } catch (e) {
                console.error(e);
            }
        }

        async function loadTopics() {
            try {
                const res = await fetch('/api/v1/topics');
                if (!res.ok) throw new Error("Failed to fetch topics");
                const topics = await res.json();

                const tbody = document.getElementById('topics-tbody');
                const select = document.getElementById('pub-topic');

                select.innerHTML = '<option value="">Select Topic...</option>';
                let totalPartitions = 0;

                if (topics.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No topics exist yet. Create one using the form on the left!</td></tr>';
                    document.getElementById('stat-partitions').textContent = '0';
                    loadMetrics();
                    return;
                }

                tbody.innerHTML = '';
                topics.forEach(t => {
                    totalPartitions += t.partition_count;

                    const opt = document.createElement('option');
                    opt.value = t.name;
                    opt.textContent = `${t.name} (${t.partition_count} partitions)`;
                    select.appendChild(opt);

                    const earliest = t.partitions.map(p => p.earliest_offset).join(', ');
                    const latest = t.partitions.map(p => p.latest_offset).join(', ');
                    const segments = t.partitions.reduce((sum, p) => sum + p.segment_count, 0);

                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td style="font-weight: 600;"><span class="badge" style="font-size: 13px;">${t.name}</span></td>
                        <td>${t.partition_count}</td>
                        <td class="mono">[${earliest}]</td>
                        <td class="mono">[${latest}]</td>
                        <td>${segments}</td>
                        <td><button class="secondary" onclick="inspectTopic('${t.name}', 0)">View P0</button></td>
                    `;
                    tbody.appendChild(tr);
                });

                document.getElementById('stat-partitions').textContent = totalPartitions;
                loadMetrics();

                if (!currentInspectTopic && topics.length > 0) {
                    inspectTopic(topics[0].name, 0);
                }
            } catch (err) {
                showToast("Error loading topics: " + err.message, true);
            }
        }

        async function inspectTopic(topic, partition) {
            currentInspectTopic = topic;
            currentInspectPartition = partition;
            document.getElementById('inspector-title').textContent = `Messages: ${topic} (Partition ${partition})`;
            refreshMessages();
        }

        async function refreshMessages() {
            if (!currentInspectTopic) return;
            const tbody = document.getElementById('messages-tbody');
            try {
                const res = await fetch(`/api/v1/topics/${currentInspectTopic}/partitions/${currentInspectPartition}/messages?offset=0&limit=50`);
                if (!res.ok) throw new Error("Failed to fetch messages");
                const data = await res.json();

                if (data.records.length === 0) {
                    tbody.innerHTML = `<tr><td colspan="5" class="empty-state">No messages committed to ${currentInspectTopic} (P${currentInspectPartition}) yet.</td></tr>`;
                    return;
                }

                tbody.innerHTML = '';
                data.records.forEach(rec => {
                    const time = new Date(rec.timestamp_ms).toLocaleTimeString();
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td class="mono" style="font-weight: 700; color: var(--accent);">${rec.offset}</td>
                        <td><span class="badge">P${currentInspectPartition}</span></td>
                        <td class="mono" style="color: var(--text-secondary);">${time}</td>
                        <td class="mono">${rec.key || '<em style="color: #6e7681;">none</em>'}</td>
                        <td class="mono" style="word-break: break-all;">${rec.payload}</td>
                    `;
                    tbody.appendChild(tr);
                });
            } catch (e) {
                showToast(e.message, true);
            }
        }

        // Form: Create Topic
        document.getElementById('create-topic-form').addEventListener('submit', async (e) => {
            e.preventDefault();
            const name = document.getElementById('topic-name').value.trim();
            const partitions = parseInt(document.getElementById('topic-partitions').value, 10);

            try {
                const res = await fetch('/api/v1/topics', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ name, partitions })
                });

                if (res.ok) {
                    showToast(`Topic '${name}' created with ${partitions} partitions!`);
                    document.getElementById('topic-name').value = '';
                    loadTopics();
                } else {
                    const err = await res.json();
                    showToast(err.error || "Failed to create topic", true);
                }
            } catch (e) {
                showToast(e.message, true);
            }
        });

        // Form: Produce Message
        document.getElementById('publish-form').addEventListener('submit', async (e) => {
            e.preventDefault();
            const topic = document.getElementById('pub-topic').value;
            const key = document.getElementById('pub-key').value.trim() || null;
            const payload = document.getElementById('pub-payload').value;
            const partVal = document.getElementById('pub-partition').value;
            const partition = partVal !== '' ? parseInt(partVal, 10) : null;

            if (!topic) {
                showToast("Please select a topic", true);
                return;
            }

            try {
                const res = await fetch(`/api/v1/topics/${topic}/publish`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ key, payload, partition })
                });

                if (res.ok) {
                    const data = await res.json();
                    showToast(`Published to ${data.topic} [P${data.partition}] at offset ${data.offset}!`);
                    document.getElementById('pub-payload').value = '';
                    loadTopics();
                    if (currentInspectTopic === topic) {
                        refreshMessages();
                    }
                } else {
                    const err = await res.json();
                    showToast(err.error || "Failed to produce message", true);
                }
            } catch (e) {
                showToast(e.message, true);
            }
        });

        // Auto initial load
        loadTopics();
        setInterval(loadTopics, 5000);
    </script>
</body>
</html>
"#;

pub async fn dashboard_page() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}
