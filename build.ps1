<#
  Сборка аддона TrendExport.
  Требуется JDK 11+ (по умолчанию берётся javac из PATH, иначе укажите -Jdk "C:\Program Files\Java\jdk-21.0.11").

  Примеры:
    .\build.ps1
    .\build.ps1 -Jdk "C:\Program Files\Java\jdk-21.0.11"
#>
param(
    [string]$Jdk = "",
    [string]$ApiJar = "F:\Users\Maxim.Efremov\Documents\deepseek-harness\webctrl_addons\directaccess-api-addon-1.7.0.jar",
    [string]$ServletJar = "C:\Program Files\Apache Software Foundation\Tomcat 9.0\lib\servlet-api.jar",
    [string]$PgJar = ""
)

$ErrorActionPreference = "Stop"
$proj = $PSScriptRoot
$stage = Join-Path $proj "build\stage"
$dist = Join-Path $proj "dist"
if (-not $PgJar) { $PgJar = Join-Path $proj "lib\postgresql-42.7.13.jar" }

# --- инструменты ---
if ($Jdk) {
    $javac = Join-Path $Jdk "bin\javac.exe"
    $jar = Join-Path $Jdk "bin\jar.exe"
} else {
    $javac = (Get-Command javac.exe -ErrorAction SilentlyContinue).Source
    $jar = (Get-Command jar.exe -ErrorAction SilentlyContinue).Source
    if (-not $javac -and $env:JAVA_HOME) { $javac = Join-Path $env:JAVA_HOME "bin\javac.exe" }
    if (-not $jar -and $env:JAVA_HOME) { $jar = Join-Path $env:JAVA_HOME "bin\jar.exe" }
}
if (-not $javac -or -not (Test-Path $javac)) { throw "javac не найден. Укажите -Jdk." }
if (-not $jar -or -not (Test-Path $jar)) { throw "jar не найден. Укажите -Jdk." }
if (-not (Test-Path $ApiJar)) { throw "нет add-on API: $ApiJar" }
if (-not (Test-Path $ServletJar)) { throw "нет servlet-api: $ServletJar" }
if (-not (Test-Path $PgJar)) { throw "нет PostgreSQL JDBC: $PgJar" }

Write-Host "javac: $javac"
Write-Host "api  : $ApiJar"
Write-Host "web  : $ServletJar"
Write-Host "pg   : $PgJar"

# --- чистая сборка ---
Remove-Item (Join-Path $proj "build") -Recurse -Force -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force -Path (Join-Path $stage "webapp\WEB-INF\classes") | Out-Null
New-Item -ItemType Directory -Force -Path $dist | Out-Null

# --- компиляция ---
$sources = Get-ChildItem -Recurse (Join-Path $proj "src\java") -Filter *.java | ForEach-Object { $_.FullName }
if (-not $sources) { throw "нет исходников в src\java" }
$cp = "$ApiJar;$ServletJar;$PgJar"
# stderr javac (предупреждения) не должен трактоваться как сбой: снимаем Stop на время вызова
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
$compileLog = & $javac --release 11 -encoding UTF-8 -Xlint:all,-deprecation -cp $cp -d (Join-Path $stage "webapp\WEB-INF\classes") $sources 2>&1
$compileExit = $LASTEXITCODE
$ErrorActionPreference = $prevEap
if ($compileLog) {
    $compileLog | ForEach-Object { Write-Host ([string]$_) }
}
if ($compileExit -ne 0) { throw "компиляция не удалась (exit $compileExit)" }

# --- раскладка addon-архива: info.xml + META-INF + webapp/ ---
Copy-Item (Join-Path $proj "web\info.xml") (Join-Path $stage "info.xml")
Copy-Item (Join-Path $proj "web\META-INF") (Join-Path $stage "META-INF") -Recurse
Copy-Item (Join-Path $proj "web\WEB-INF\*") (Join-Path $stage "webapp\WEB-INF") -Recurse -Force

# драйвер PostgreSQL кладём в WEB-INF/lib аддона
$libDir = Join-Path $stage "webapp\WEB-INF\lib"
New-Item -ItemType Directory -Force -Path $libDir | Out-Null
Copy-Item $PgJar (Join-Path $libDir (Split-Path $PgJar -Leaf)) -Force

# версия из info.xml подставляется в страницу — видно в шапке и понятно, что установилось
$infoText = [System.IO.File]::ReadAllText((Join-Path $proj "web\info.xml"))
$verMatch = [regex]::Match($infoText, "<version>([^<]+)</version>")
if (-not $verMatch.Success) { throw "не найден <version> в web\info.xml" }
$version = $verMatch.Groups[1].Value.Trim()
$html = [System.IO.File]::ReadAllText((Join-Path $proj "web\index.html"))
$html = $html.Replace("__VERSION__", $version)
# страница называется app.html: её отдаёт PageServlet с запретом кэширования
[System.IO.File]::WriteAllText((Join-Path $stage "webapp\app.html"), $html, (New-Object System.Text.UTF8Encoding($false)))
[System.IO.File]::WriteAllText((Join-Path $stage "webapp\version.txt"), $version, (New-Object System.Text.UTF8Encoding($false)))
Write-Host "version: $version"

# --- упаковка ---
$out = Join-Path $dist "TrendExport.addon"
if (Test-Path $out) { Remove-Item $out -Force }
& $jar --create --file $out -C $stage .
if ($LASTEXITCODE -ne 0) { throw "упаковка не удалась (exit $LASTEXITCODE)" }

Write-Host ""
Write-Host ("готово: {0} ({1:N0} байт)" -f $out, (Get-Item $out).Length) -ForegroundColor Green
