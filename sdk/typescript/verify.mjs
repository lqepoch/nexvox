// Verify the SDK with a trusted local compiler; no shell, installer, or service credentials.
// 使用可信的本地编译器验证 SDK；不使用 shell、安装程序或服务凭据。
import {spawnSync} from "node:child_process";
import {mkdtempSync, realpathSync, rmSync, statSync} from "node:fs";
import {tmpdir} from "node:os";
import {isAbsolute, join} from "node:path";
import {fileURLToPath} from "node:url";

const root = fileURLToPath(new URL(".", import.meta.url));
const requiredNode = "24.24.0";
const requiredCompiler = "Version 5.8.3";

function compilerPath(args) {
  const legacy = process.env.TSC_JS;
  if (args.length !== 0 && (args.length !== 2 || args[0] !== "--tsc" || legacy !== undefined)) {
    throw new Error("use either --tsc with an absolute path or TSC_JS");
  }
  const value = args.length === 2 ? args[1] : legacy;
  if (!value || !isAbsolute(value)) {
    throw new Error("an absolute path to the trusted TypeScript compiler script is required");
  }
  let path;
  try {
    path = realpathSync(value);
    if (!statSync(path).isFile()) throw new Error();
  } catch {
    throw new Error("the supplied TypeScript compiler is not a readable file");
  }
  return path;
}

function run(label, args, work, budget, expected) {
  // Keep platform-required system information, but do not forward credentials or Node flags.
  // 保留系统必需的信息，不转发凭据或 Node 参数。
  const win = process.platform === "win32" && process.env.SystemRoot;
  const env = {
    ...(win ? {SystemRoot: win} : {}),
    HOME: work, USERPROFILE: work, TMPDIR: work, TEMP: work, TMP: work,
    NEXVOX_SDK_BUILD: work,
  };
  const child = spawnSync(process.execPath, args, {
    cwd: root, env, encoding: "utf8", shell: false, windowsHide: true,
    timeout: budget, killSignal: "SIGKILL", maxBuffer: 512 * 1024,
  });
  if (child.error) {
    throw new Error(child.error.code === "ETIMEDOUT" ? `${label} exceeded its time budget` : `${label} could not complete`);
  }
  if (expected !== undefined) {
    if (child.status !== 0 || child.stdout.trim() !== expected) {
      throw new Error(`${label} must report ${expected}`);
    }
    console.log(expected);
  } else {
    if (child.stdout) process.stdout.write(child.stdout);
    if (child.stderr) process.stderr.write(child.stderr);
    if (child.status !== 0) throw new Error(`${label} failed`);
  }
}

function verify() {
  if (process.versions.node !== requiredNode) throw new Error(`Node ${requiredNode} is required`);
  const compiler = compilerPath(process.argv.slice(2));
  const work = mkdtempSync(join(tmpdir(), "nexvox-ts-sdk-"));
  try {
    console.log(`Node ${requiredNode}`);
    run("TypeScript compiler", [compiler, "--version"], work, 10_000, requiredCompiler);
    run("TypeScript compile", [compiler, "--project", join(root, "tsconfig.json"), "--outDir", work], work, 60_000);
    // A single native test file does not need a worker subprocess that could outlive a timeout.
    // 单个原生测试文件无需另启在超时后可能残留的工作进程。
    run("TypeScript smoke", ["--test", "--test-isolation=none", join(root, "client.test.mjs")], work, 60_000);
  } finally {
    rmSync(work, {recursive: true, force: true, maxRetries: 3, retryDelay: 50});
  }
}

try {
  verify();
} catch (err) {
  console.error(err instanceof Error ? err.message : "TypeScript verification failed");
  process.exitCode = 1;
}
