#define AppVersion GetEnv("ICEGRAPH_VERSION")

[Setup]
AppId={{4F2B7A3C-9E1D-4C5B-8A6F-2D3E4B5C6A7D}
AppName=IceGraph
AppVersion={#AppVersion}
AppPublisher=IceGraph
AppPublisherURL=https://github.com/YanivZalach/IceGraph
DefaultDirName={localappdata}\Programs\IceGraph
DefaultGroupName=IceGraph
PrivilegesRequired=lowest
DisableProgramGroupPage=yes
OutputDir=..\..\build
OutputBaseFilename=IceGraph-{#AppVersion}-windows-x64-setup
SetupIconFile=..\..\build\icegraph.ico
UninstallDisplayIcon={app}\IceGraph.exe
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
LicenseFile=..\..\LICENSE

[Tasks]
Name: "desktopicon"; Description: "Create a desktop shortcut"; GroupDescription: "Shortcuts:"; Flags: unchecked

[Files]
Source: "..\..\build\dist\IceGraph\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\IceGraph"; Filename: "{app}\IceGraph.exe"
Name: "{autodesktop}\IceGraph"; Filename: "{app}\IceGraph.exe"; Tasks: desktopicon

[Run]
Filename: "{app}\IceGraph.exe"; Description: "Start IceGraph"; Flags: nowait postinstall skipifsilent
