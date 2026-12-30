# DroidBridge Wake-on-Push Relay (Cloudflare Workers Free)

A tiny, zero-idle-battery wake relay for DroidBridge that runs on the **Cloudflare Workers Free plan** (`100,000` requests/day + SQLite Durable Objects, **\$0/month, no credit card**) paired with **Firebase Spark Free (FCM)**.

## How It Works
1. While your phone is idle, DroidBridge holds **zero** tunnels, **zero** WebSockets, and **zero** keepalives (`~0.00 mAh` incremental battery drain).
2. When an MCP client (Gemini, Claude, ChatGPT) calls your `https://droidbridge-relay.<you>.workers.dev` URL, this Durable Object holds the HTTP request open (up to 25s) and sends a High-Priority FCM push to wake your phone.
3. DroidBridge wakes up, opens a temporary WebSocket to `/_relay/connect`, and serves the held request (and any follow-up calls).
4. After 3 minutes of inactivity, DroidBridge closes the WebSocket and goes back to `0.00 mAh` sleep.

## 2-Minute Deploy Guide (No Credit Card)
1. Install dependencies:
   ```bash
   cd relay
   npm install
   ```
2. Log in to your free Cloudflare account:
   ```bash
   npx wrangler login
   ```
3. Set the 4 encrypted secrets (from your Firebase Service Account JSON + a random shared secret you pick):
   ```bash
   npx wrangler secret put FIREBASE_PROJECT_ID
   npx wrangler secret put FIREBASE_CLIENT_EMAIL
   npx wrangler secret put FIREBASE_PRIVATE_KEY
   npx wrangler secret put RELAY_SECRET
   ```
4. Deploy:
   ```bash
   npx wrangler deploy
   ```
5. Paste the deployed `https://droidbridge-relay.<you>.workers.dev` URL and your `RELAY_SECRET` into DroidBridge's **Remote Access → Wake-on-Push** settings.
