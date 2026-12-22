# Builds the release executables and the NSIS and MSI installers without local paths in them.
#
# Rust stores source file paths in executables for panic messages. Dependencies live under
# the user profile, so a plain release build would reveal the name of whoever built it.
# This script replaces those path prefixes with neutral names such as "/cargo".

$ErrorActionPreference = 'Stop'

function Assert-LastCommandSucceeded([string]$Step) {
    if ($LASTEXITCODE -ne 0) { throw "$Step failed with exit code $LASTEXITCODE." }
}

$checkout = Split-Path -Parent $PSScriptRoot
$previousFlags = $env:CARGO_ENCODED_RUSTFLAGS

Push-Location $checkout
try {
    $metadata = cargo metadata --no-deps --format-version 1 | ConvertFrom-Json
    Assert-LastCommandSucceeded 'cargo metadata'

    $userProfile = $env:USERPROFILE
    $cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $userProfile '.cargo' }
    $rustupHome = if ($env:RUSTUP_HOME) { $env:RUSTUP_HOME } else { Join-Path $userProfile '.rustup' }

    $neutralNames = @{}
    if ($userProfile) { $neutralNames[$userProfile] = '/user' }
    if ($cargoHome) { $neutralNames[$cargoHome] = '/cargo' }
    if ($rustupHome) { $neutralNames[$rustupHome] = '/rustup' }
    if ($checkout) { $neutralNames[$checkout] = '/diskdrift' }
    if ($metadata.target_directory) { $neutralNames[$metadata.target_directory] = '/target' }

    # CARGO_ENCODED_RUSTFLAGS separates flags with 0x1F, so paths may contain spaces.
    # It overrides RUSTFLAGS and any rustflags in Cargo config files. Flags from the
    # environment are kept here; if the project adds a Cargo config with rustflags, add them too.
    $separator = [string][char]0x1F
    $flags = @()
    if ($previousFlags) { $flags += $previousFlags -split $separator }
    elseif ($env:RUSTFLAGS) { $flags += -split $env:RUSTFLAGS }

    # When several prefixes match, rustc uses the last one, so the longest paths go last.
    foreach ($path in $neutralNames.Keys | Sort-Object Length) {
        $flags += "--remap-path-prefix=$path=$($neutralNames[$path])"
    }
    $env:CARGO_ENCODED_RUSTFLAGS = $flags -join $separator

    cargo build --release --package diskdrift-bench
    Assert-LastCommandSucceeded 'Building diskdrift-bench'

    # Builds the UI, diskdrift-app.exe and both installers.
    Set-Location (Join-Path $checkout 'crates/diskdrift-app')
    cargo tauri build
    Assert-LastCommandSucceeded 'Building the desktop app and installers'
}
finally {
    $env:CARGO_ENCODED_RUSTFLAGS = $previousFlags
    Pop-Location
}
