# KCM plugin for Claude Code

Connect Claude Code to your [KCM](https://kcmhub.io) instance (Kafka Cluster Manager) and ask it to review a Kafka
cluster, explain a lagging consumer group, diagnose a failed connector or audit topics.

Everything is **read only**. The plugin uses the MCP server built into KCM: Claude sees what the rights of your KCM
token allow, no tool changes anything, and no tool returns the content of Kafka messages.

| Skill | What it does |
|---|---|
| `/kcm:cluster-review [cluster]` | Health review of one cluster: brokers, replication, risky topics, consumer groups, connectors. Prioritized findings with suggested actions |
| `/kcm:lag-triage [group] [cluster]` | One consumer group: stuck, too slow, growing, stopped, close to losing messages or catching up, with the forecast of the delay and of the time before data loss (KCM 1.9.0), the recent rebalances (KCM 1.10.0), and what to check next |
| `/kcm:connector-triage [connector] [cluster]` | A failed connector or task: root error, consumer group and topics behind it, likely causes, safe way back |
| `/kcm:topic-audit [cluster] [prefix]` | Topics of a cluster or prefix: the hygiene findings of KCM (requires KCM 1.9.0), then durability, retention, partitions, schemas, consumers and naming |

You can also simply ask in your own words: Claude picks the skill that fits.

## Prerequisites

- **KCM 1.8.0 or later**, reachable from the computer that runs Claude Code. Every edition has the MCP server. **KCM 1.9.0 or later** is needed for the forecast of `lag-triage` and for the hygiene findings of `topic-audit` (tool `get_topic_hygiene`). **KCM 1.10.0 or later** is needed for the rebalances in `lag-triage` and `cluster-review` (tool `get_consumer_group_rebalances`). The traffic anomalies of `cluster-review` (tool `get_traffic_anomalies`) also need KCM 1.10.0. The MCP server of KCM 1.10.0 has fifteen read-only tools, thirteen in 1.9.0, twelve before.
- The **MCP server turned on** in KCM (it is by default): Settings > System > General, `mcp.server.enabled`.
- A **service account token**, read only (see below). Service accounts come with the Team and Enterprise editions: with
  the other editions, use a personal token (see below).
- **Claude Code 2.1.285 or later** (run `claude --version`).

## 1. Create a token in KCM

1. In KCM, open **Settings > Users > Service Accounts** and create a service account, for example `claude-code`.
2. Give it read rights on the clusters to review only, for example the VIEWER role on one environment. Add read rights
   on Kafka Connect and Schema Registry for the connector and schema checks.
3. Create a token for it with the **Read only** option and an expiry date. Copy it: it is shown once.

Without service accounts (Community and Starter editions), use a personal token: your name at the top right of KCM,
**Generate token**. It is tied to your session, so it expires soon and must be configured again, and it carries all your
rights. The MCP tools stay read only, but the token itself is not: prefer a service account when your edition has them.

## 2. Install the plugin

In Claude Code:

```
/plugin marketplace add kcmhub/kcm-claude-plugin
/plugin install kcm@kcmhub
```

Claude Code asks for two values:

| Option | Value |
|---|---|
| KCM MCP URL (`mcp_url`) | Full URL of the endpoint, for example `https://kcm.example.com/api/v1/mcp` |
| KCM token (`mcp_token`) | The token, starting with `kcm_sa_`. The input is masked |

Run `/reload-plugins` or restart Claude Code, then check with `/mcp` that `plugin:kcm:kcm` is connected.

To change the values later: `/plugin configure kcm@kcmhub`.

### From a shell

`claude plugin install kcm@kcmhub` never asks for the values. Run `/plugin configure kcm@kcmhub` in Claude Code afterwards,
or see `claude plugin configure --help` for automation.

## Example prompts

- `/kcm:cluster-review shop-prod-eu`
- `/kcm:lag-triage fraud-detector on shop-prod-eu`
- `/kcm:connector-triage` (finds the failed connectors by itself)
- `/kcm:topic-audit shop-prod-eu payments.*`
- "Is anything about to lose messages on the production clusters?"
- "Which topics of shop-prod-eu have a replication factor of 1?"

For a run without interaction:

```bash
claude -p "/kcm:cluster-review shop-prod-eu" > review.md
```

The skills pre-approve the read-only KCM tools they need. When you ask in your own words, Claude Code asks before it runs
the skill. Without interaction, allow it on the command line:

```bash
claude -p "Why is fraud-detector lagging?" --allowedTools "Skill(kcm:lag-triage)"
```

## Data sent

- The plugin talks to one server only: the KCM instance whose URL you enter. It sends your KCM token and the tool
  arguments (cluster, topic, group, connector or subject names, filters). The plugin has no analytics and contacts no
  server of its publisher.
- What KCM answers becomes part of your Claude conversation: cluster, topic, consumer group, connector, schema and
  configuration metadata, connector error traces, and audit events when the account may read them. Never the content of
  Kafka messages.
- The plugin runs no script, installs no program and contains no hook.

## Security

- **Read only, twice.** The MCP server has no tool that writes, and a read-only token refuses writes whatever the rights
  of its account. Suggested commands are for you to read and run: the skills never claim to have run them.
- **Rights of the token.** Claude sees exactly what the service account sees in KCM. Give it the least it needs, and
  one service account per person or use, so that the audit trail stays clear.
- **What Claude reads.** Cluster, topic, consumer group, connector, schema and configuration metadata become part of
  your Claude conversation, like any file it reads. Connector error traces may quote fragments of data or of target
  systems. Check that this fits your data policy.
- **Where the token is kept.** Claude Code stores it as a sensitive option, in the system keychain where one is
  supported. It is never written in the settings nor in this plugin. Prefer tokens that expire.
- **Audit trail.** KCM records each session start (`MCP_SESSION_START`) and each call (`MCP_TOOL_CALL`) with the tool,
  the cluster and the service account.
- **Revoke.** Delete the token in Settings > Users > Service Accounts. Calls are refused from then on. Uninstall with
  `/plugin uninstall kcm@kcmhub`.
- Use **https**, except for a KCM on your own computer or behind a tunnel.

## Troubleshooting

| Symptom | Cause and correction |
|---|---|
| No `kcm` server in `/mcp`, or options reported as not set | Run `/plugin configure kcm@kcmhub`, fill in both values, restart Claude Code |
| HTTP 401 | Token wrong, expired or revoked. Create a new one and configure it again |
| HTTP 403 "Origin not allowed" | The request carries a browser `Origin` that KCM does not know, usually because of a proxy or a browser based client. Claude Code sends none. Remove the header in the proxy, or add the origin to `KCM_REDIRECT_ALLOWLIST` on KCM |
| HTTP 403 "The MCP server is turned off" | An administrator set `mcp.server.enabled` to false: Settings > System > General |
| HTTP 404, or an HTML page instead of JSON | The URL must end with `/api/v1/mcp` and reach the KCM API, and KCM must be 1.8.0 or later |
| HTTP 400 "Unsupported MCP protocol version" | Update KCM or Claude Code |
| Connection refused or timeout | KCM not reachable from this computer: VPN, tunnel, port, certificate |
| `KCM-CG-HEALTH-BUSY` | KCM runs one consumer group analysis per cluster at a time. Another user or session is running one: try again in a few seconds |
| `KCM-TOPIC-HYGIENE-BUSY` | Same for the topic hygiene analysis (KCM 1.9.0): try again in a few seconds |
| Tool `get_topic_hygiene` unknown, or no `forecast` in the answers | KCM is older than 1.9.0. The skills then fall back to the other tools, with less detail |
| Tool `get_consumer_group_rebalances` unknown | KCM is older than 1.10.0. The skills go on without the rebalances |
| Tool `get_traffic_anomalies` unknown | KCM is older than 1.10.0. `cluster-review` goes on without the traffic anomalies |
| Traffic anomalies always empty, `observed: false` | Traffic anomalies are looked for only on clusters with metrics enabled, and need at least 3 days of traffic history |
| Rebalance counts always 0, `observationEnabled: false` | Rebalances are observed only on clusters with metrics enabled: turn metrics on for the cluster in KCM |
| Empty lists, "none visible to this token" | Rights of the service account. An empty list does not prove that nothing exists. Ask a KCM administrator |
| Connectors or schemas missing only | The account has no right on that Kafka Connect cluster or Schema Registry |
| No `CONSUMER_STUCK`, `LAG_GROWING`, `WILL_NOT_CATCH_UP` or `DATA_LOSS_RISK` signal ever, and an empty `forecast` | They need the lag history: turn metrics on for the cluster in KCM |
| Audit events refused | Only global ADMIN, AUDITOR and SECURITY_ADMIN accounts read the audit trail |

## License

[Apache License 2.0](LICENSE).
