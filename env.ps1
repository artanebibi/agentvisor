$env:KUBECONFIG = "$PSScriptRoot\.kube\config"
$env:GOROOT = "$PSScriptRoot\.tools\go"
foreach ($dir in "$PSScriptRoot\.tools\go\bin", "$PSScriptRoot\.tools\bin") {
    if (($env:Path -split ';') -notcontains $dir) { $env:Path = "$dir;$env:Path" }
}
