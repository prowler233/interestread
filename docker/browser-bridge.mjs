// Keep OpenCLI's loopback-only daemon intact. Only Docker's host-loopback port reaches this proxy.
import { spawn } from "node:child_process";
import net from "node:net";
const daemon = spawn(process.execPath, ["/usr/local/lib/node_modules/@jackwener/opencli/dist/src/daemon.js"], { stdio: "inherit" });
const server = net.createServer(client => {
  const upstream = net.connect({ host: "127.0.0.1", port: 19825 });
  client.pipe(upstream).pipe(client);
  client.on("error", () => upstream.destroy());
  upstream.on("error", () => client.destroy());
  client.on("close", () => upstream.destroy());
  upstream.on("close", () => client.destroy());
});
server.listen(19826, "0.0.0.0");
server.on("error", () => { daemon.kill("SIGTERM"); process.exitCode = 1; });
for (const signal of ["SIGTERM", "SIGINT"]) process.on(signal, () => { server.close(); daemon.kill(signal); });
daemon.on("exit", code => { server.close(); process.exit(code ?? 1); });
