<# :
@echo off
chcp 65001 >nul
title وكيل ميكي على جهازك
powershell -NoProfile -ExecutionPolicy Bypass -Command "$p='%~f0'; iex ([IO.File]::ReadAllText($p))"
echo.
pause
exit /b
#>
# ============================================================
#  وكيل ميكي - من غير أي تنصيب: PowerShell + Chrome اللي عندك
#  دوس على الملف ده مرتين، والصق مفتاح الجهاز أول مرة وخلاص.
# ============================================================
$ErrorActionPreference = 'Stop'
$Server = 'https://miki-arabic.onrender.com'
$Port = 9222
$TokenFile = Join-Path (Split-Path -Parent $MyInvocation.MyCommand.Path) 'miki-token.txt'
if (-not $TokenFile -or -not (Test-Path $TokenFile)) { $TokenFile = Join-Path $env:TEMP 'miki-token.txt' }

Write-Host '================================================' -ForegroundColor Cyan
Write-Host '  وكيل ميكي - بيخلي ميكي يفتح مواقع على جهازك' -ForegroundColor Cyan
Write-Host '================================================' -ForegroundColor Cyan

$Token = ''
if (Test-Path $TokenFile) { $Token = (Get-Content -LiteralPath $TokenFile -Raw).Trim() }
if (-not $Token) {
  $Token = (Read-Host 'الصق مفتاح الجهاز وادوس Enter').Trim()
  if (-not $Token) { Write-Host 'المفتاح فاضي. اقفل وشغّل الملف تاني.' -ForegroundColor Red; exit 1 }
  Set-Content -LiteralPath $TokenFile -Value $Token -Encoding UTF8
}

function Find-Chrome {
  $paths = @(
    "$env:ProgramFiles\Google\Chrome\Application\chrome.exe",
    "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe",
    "$env:LOCALAPPDATA\Google\Chrome\Application\chrome.exe",
    "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
    "${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe"
  )
  foreach ($p in $paths) { if ($p -and (Test-Path $p)) { return $p } }
  return $null
}

function Start-DebugBrowser {
  try {
    $r = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/version" -TimeoutSec 3
    if ($r.webSocketDebuggerUrl) { return }
  } catch { }
  $bin = Find-Chrome
  if (-not $bin) { throw 'مش لاقي Chrome ولا Edge على الجهاز.' }
  $profile = Join-Path $env:TEMP 'miki-chrome-profile'
  Start-Process -FilePath $bin -ArgumentList @(
    "--remote-debugging-port=$Port", "--user-data-dir=$profile",
    '--no-first-run', '--no-default-browser-check', 'about:blank'
  ) | Out-Null
  for ($i = 0; $i -lt 20; $i++) {
    Start-Sleep -Milliseconds 700
    try {
      $r = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/version" -TimeoutSec 3
      if ($r.webSocketDebuggerUrl) { return }
    } catch { }
  }
  throw 'المتصفح مفتحش على منفذ التصحيح.'
}

function New-CdpSession {
  $list = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/list" -TimeoutSec 5
  $page = $list | Where-Object { $_.type -eq 'page' } | Select-Object -First 1
  if (-not $page) {
    Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/new?about:blank" -Method Put -TimeoutSec 5 | Out-Null
    Start-Sleep -Milliseconds 800
    $list = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/list" -TimeoutSec 5
    $page = $list | Where-Object { $_.type -eq 'page' } | Select-Object -First 1
  }
  if (-not $page) { throw 'مفيش صفحة في المتصفح.' }
  $ws = New-Object System.Net.WebSockets.ClientWebSocket
  $ct = [System.Threading.CancellationToken]::None
  $ws.ConnectAsync([Uri]$page.webSocketDebuggerUrl, $ct).Wait(10000) | Out-Null
  if ($ws.State -ne 'Open') { throw 'مش قادر أتكلم مع المتصفح.' }
  return @{ Socket = $ws; Id = 0 }
}

function Send-Cdp($session, $method, $params) {
  $session.Id++
  $id = $session.Id
  $payload = @{ id = $id; method = $method; params = $params } | ConvertTo-Json -Depth 8 -Compress
  $bytes = [Text.Encoding]::UTF8.GetBytes($payload)
  $seg = New-Object ArraySegment[byte] -ArgumentList @(,$bytes)
  $session.Socket.SendAsync($seg, [System.Net.WebSockets.WebSocketMessageType]::Text, $true, [System.Threading.CancellationToken]::None).Wait(10000) | Out-Null
  $buffer = New-Object byte[] 4194304
  $deadline = (Get-Date).AddSeconds(60)
  while ((Get-Date) -lt $deadline) {
    $ms = New-Object System.IO.MemoryStream
    do {
      $segIn = New-Object ArraySegment[byte] -ArgumentList @(,$buffer)
      $res = $session.Socket.ReceiveAsync($segIn, [System.Threading.CancellationToken]::None).Result
      $ms.Write($buffer, 0, $res.Count)
    } while (-not $res.EndOfMessage)
    $text = [Text.Encoding]::UTF8.GetString($ms.ToArray())
    $obj = $text | ConvertFrom-Json
    if ($obj.id -eq $id) {
      if ($obj.error) { throw ("CDP: " + $obj.error.message) }
      return $obj.result
    }
  }
  throw "CDP timeout: $method"
}

function Invoke-DeviceCommand($command) {
  $session = New-CdpSession
  $out = @{ text = ''; url = ''; screenshot = ''; error = '' }
  try {
    Send-Cdp $session 'Page.enable' @{} | Out-Null
    Send-Cdp $session 'Runtime.enable' @{} | Out-Null
    if ($command.action -eq 'open') {
      Send-Cdp $session 'Page.navigate' @{ url = $command.url } | Out-Null
      Start-Sleep -Milliseconds 2500
    } elseif ($command.action -eq 'click') {
      $sel = $command.selector | ConvertTo-Json -Compress
      $js = "(() => { const el = document.querySelector($sel); if (!el) return false; el.click(); return true; })()"
      $r = Send-Cdp $session 'Runtime.evaluate' @{ expression = $js; returnByValue = $true }
      if ($r.result.value -ne $true) { throw 'مفيش عنصر بالشكل ده في الصفحة' }
      Start-Sleep -Milliseconds 1500
    } elseif ($command.action -eq 'type') {
      $sel = $command.selector | ConvertTo-Json -Compress
      $val = $command.text | ConvertTo-Json -Compress
      $js = "(() => { const el = document.querySelector($sel); if (!el) return false; el.focus(); el.value = $val; el.dispatchEvent(new Event('input', { bubbles: true })); return true; })()"
      $r = Send-Cdp $session 'Runtime.evaluate' @{ expression = $js; returnByValue = $true }
      if ($r.result.value -ne $true) { throw 'مفيش خانة بالشكل ده في الصفحة' }
    }
    $t = Send-Cdp $session 'Runtime.evaluate' @{ expression = 'document.body ? document.body.innerText : ""'; returnByValue = $true }
    $u = Send-Cdp $session 'Runtime.evaluate' @{ expression = 'location.href'; returnByValue = $true }
    $out.text = [string]$t.result.value
    $out.url = [string]$u.result.value
    try {
      $shot = Send-Cdp $session 'Page.captureScreenshot' @{ format = 'jpeg'; quality = 60 }
      $out.screenshot = [string]$shot.data
    } catch { }
  } finally {
    try { $session.Socket.Dispose() } catch { }
  }
  return $out
}

Start-DebugBrowser
Write-Host 'المتصفح جاهز. الوكيل شغال... سيب الشاشة دي مفتوحة.' -ForegroundColor Green

while ($true) {
  $payload = $null
  try {
    $payload = Invoke-RestMethod -Uri "$Server/api/device/next?token=$Token" -TimeoutSec 40 -Method Get
  } catch {
    Start-Sleep -Seconds 4
    continue
  }
  $command = $payload.command
  if (-not $command) { continue }
  $result = @{ token = $Token; id = $command.id; ok = $false; text = ''; screenshot = ''; url = ''; error = '' }
  try {
    $r = Invoke-DeviceCommand $command
    $result.text = $r.text
    $result.url = $r.url
    $result.screenshot = $r.screenshot
    $result.ok = $true
    Write-Host ("[" + $command.action + "] تم: " + $r.url) -ForegroundColor Green
  } catch {
    $result.error = [string]$_.Exception.Message
    Write-Host ("[" + $command.action + "] فشل: " + $result.error) -ForegroundColor Yellow
  }
  try {
    $json = $result | ConvertTo-Json -Depth 5 -Compress
    Invoke-RestMethod -Uri "$Server/api/device/result" -Method Post -ContentType 'application/json; charset=utf-8' -Body ([Text.Encoding]::UTF8.GetBytes($json)) -TimeoutSec 30 | Out-Null
  } catch { }
}
