# Notes

Team: Tulegenova Aida

**How to run my image:**

docker pull ghcr.io/tulegenovaaida/cdc-lab2:334d51113bda52c5f0b7f600068134f6dcb45df6

IMAGE=ghcr.io/tulegenovaaida/cdc-lab2:334d51113bda52c5f0b7f600068134f6dcb45df6 docker compose up -d

**One design decision and why:**
I used separate background queues for each peer. Messages and updates are first saved locally and then replicated in the background. This allows a node to respond quickly to clients, even if another node is unavailable. Vector clocks are used to track causal relationships and identify concurrent versions of data.

**One bug I had, how I found it, and a link to the commit that fixed it:**
One of the errors was that the HTTP server was returning a 404 before the request could reach the Snapshot endpoints. I discovered this by checking the GitHub Actions logs. I moved the default 404 response to the end of the POST request handler.
