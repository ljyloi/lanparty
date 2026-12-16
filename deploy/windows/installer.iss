; LANParty Windows Installer Script (Inno Setup 6)
; Built via: ISCC.exe /DAppVersion=0.2.0 /DStageDir=... /DOutputDir=... deploy\windows\installer.iss

#ifndef AppVersion
  #define AppVersion "0.0.0"
#endif
#ifndef StageDir
  #define StageDir "..\..\dist\win-stage"
#endif
#ifndef OutputDir
  #define OutputDir "..\..\dist"
#endif

[Setup]
AppId={{9A6E74D1-4D82-4B7A-9B9D-7E048F2E8C11}
AppName=LANParty
AppVersion={#AppVersion}
AppVerName=LANParty {#AppVersion}
AppPublisher=LANParty Open Source
AppPublisherURL=https://ljyloi.github.io/lanparty/
AppSupportURL=https://github.com/ljyloi/lanparty/issues
AppUpdatesURL=https://github.com/ljyloi/lanparty/releases
DefaultDirName={autopf}\LANParty
DefaultGroupName=LANParty
AllowNoIcons=yes
PrivilegesRequired=admin
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
SetupIconFile=lanparty.ico
UninstallDisplayIcon={app}\lanparty-gui.exe
UninstallDisplayName=LANParty ({#AppVersion})
OutputDir={#OutputDir}
OutputBaseFilename=LANParty-Setup-windows-amd64
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern
CloseApplications=yes
RestartApplications=no
DisableProgramGroupPage=yes

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "Create a &desktop shortcut (创建桌面快捷方式)"; GroupDescription: "Additional shortcuts:"; Flags: checkedonce

[Files]
Source: "{#StageDir}\lanparty-gui.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#StageDir}\lanparty-agent.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#StageDir}\wintun.dll"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#StageDir}\WINTUN-LICENSE.txt"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#StageDir}\THIRD_PARTY_LICENSES.txt"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{autoprograms}\LANParty\LANParty"; Filename: "{app}\lanparty-gui.exe"; WorkingDir: "{app}"; IconFilename: "{app}\lanparty-gui.exe"
Name: "{autoprograms}\LANParty\Uninstall LANParty"; Filename: "{uninstallexe}"
Name: "{autodesktop}\LANParty"; Filename: "{app}\lanparty-gui.exe"; WorkingDir: "{app}"; IconFilename: "{app}\lanparty-gui.exe"; Tasks: desktopicon

[Registry]
Root: HKCR; Subkey: "lanparty"; ValueType: string; ValueName: ""; ValueData: "URL:LANParty Protocol"; Flags: uninsdeletekey
Root: HKCR; Subkey: "lanparty"; ValueType: string; ValueName: "URL Protocol"; ValueData: ""
Root: HKCR; Subkey: "lanparty\DefaultIcon"; ValueType: string; ValueName: ""; ValueData: """{app}\lanparty-gui.exe"",0"
Root: HKCR; Subkey: "lanparty\shell\open\command"; ValueType: string; ValueName: ""; ValueData: """{app}\lanparty-gui.exe"" ""%1"""
Root: HKCU; Subkey: "Software\Classes\lanparty"; Flags: uninsdeletekey dontcreatekey

[Run]
Filename: "{app}\lanparty-gui.exe"; Description: "Launch LANParty (立即启动 LANParty)"; Flags: nowait postinstall skipifsilent shellexec
