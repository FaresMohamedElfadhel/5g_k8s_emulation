
[CmdletBinding(SupportsShouldProcess)]
param([string]$Profile = 'minikube')

. "$PSScriptRoot/common.ps1"

foreach ($ns in $Namespaces) {
    if (
        (Assert-LabNamespace $ns) -and
        $PSCmdlet.ShouldProcess(
            "$Profile/$ns",
            'Delete labeled emulator resources'
        )
    ) {
        Invoke-Kube -n $ns delete 'deployments,services,configmaps,resourcequotas,roles,rolebindings,serviceaccounts' -l $LabLabel
    }
}
