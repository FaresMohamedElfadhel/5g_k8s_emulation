$ErrorActionPreference = 'Stop'
$LabRoot = Split-Path $PSScriptRoot -Parent
$LabLabel = 'app.kubernetes.io/part-of=5g-core-emulator'
$Namespaces = @('core', 'slice-a', 'slice-b')

function Invoke-Native([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed with exit code $LASTEXITCODE." }
}

function Invoke-Kube {
    Invoke-Native kubectl (@('--context', $Profile) + $args)
}

function Assert-LabNamespace([string]$Namespace) {
    $raw = Invoke-Kube get namespace $Namespace --ignore-not-found -o json
    if (!$raw) { return $false }
    $existing = $raw | ConvertFrom-Json
    if ($existing.metadata.labels.'app.kubernetes.io/part-of' -ne '5g-core-emulator') {
        throw "Namespace $Namespace already exists and belongs to another project."
    }
    return $true
}
