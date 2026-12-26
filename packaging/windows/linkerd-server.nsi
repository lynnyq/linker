; Linker Server 的 Windows 安装器（NSIS 3）
;
; 由 CI 调用，参数通过 -D 传入：
;   -DVERSION=0.1.0 -DBINPATH=<abs>\target\<triple>\release
;   -DCONFIGPATH=<abs>\configs -DOUTDIR=<abs>\dist
; 本文件保持纯 ASCII，避免不同平台 makensis 的编码问题。

!include "MUI2.nsh"

!ifndef VERSION
  !define VERSION "0.0.0"
!endif
!ifndef BINPATH
  !define BINPATH "..\..\target\release"
!endif
!ifndef CONFIGPATH
  !define CONFIGPATH "..\..\configs"
!endif
!ifndef OUTDIR
  !define OUTDIR "..\..\dist"
!endif

!define APPNAME "Linker Server"
!define APPVENDOR "Linker"
!define UNINSTKEY "Software\Microsoft\Windows\CurrentVersion\Uninstall\LinkerServer"

Name "${APPNAME} ${VERSION}"
OutFile "${OUTDIR}\linkerd-server_${VERSION}_x64-setup.exe"
InstallDir "$PROGRAMFILES64\Linker"
InstallDirRegKey HKLM "Software\Linker\Server" "InstallDir"
RequestExecutionLevel admin
Unicode true
SetCompressor /SOLID lzma

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "English"

Section "Linker Server" SecMain
  SectionIn RO
  SetOutPath "$INSTDIR"
  File "/oname=linkerd-server.exe" "${BINPATH}\linkerd-server.exe"
  File "/oname=server.toml.example" "${CONFIGPATH}\server.toml.example"
  WriteUninstaller "$INSTDIR\uninstall.exe"

  CreateDirectory "$SMPROGRAMS\Linker"
  CreateShortcut "$SMPROGRAMS\Linker\Open install folder.lnk" "$INSTDIR"

  WriteRegStr HKLM "Software\Linker\Server" "InstallDir" "$INSTDIR"
  WriteRegStr HKLM "${UNINSTKEY}" "DisplayName" "${APPNAME}"
  WriteRegStr HKLM "${UNINSTKEY}" "DisplayVersion" "${VERSION}"
  WriteRegStr HKLM "${UNINSTKEY}" "Publisher" "${APPVENDOR}"
  WriteRegStr HKLM "${UNINSTKEY}" "DisplayIcon" "$INSTDIR\linkerd-server.exe"
  WriteRegStr HKLM "${UNINSTKEY}" "UninstallString" '"$INSTDIR\uninstall.exe"'
  WriteRegDWORD HKLM "${UNINSTKEY}" "NoModify" 1
  WriteRegDWORD HKLM "${UNINSTKEY}" "NoRepair" 1
SectionEnd

Section "Uninstall"
  Delete "$INSTDIR\linkerd-server.exe"
  Delete "$INSTDIR\server.toml.example"
  Delete "$INSTDIR\uninstall.exe"
  RMDir "$INSTDIR"

  Delete "$SMPROGRAMS\Linker\Open install folder.lnk"
  RMDir "$SMPROGRAMS\Linker"

  DeleteRegKey HKLM "${UNINSTKEY}"
  DeleteRegKey HKLM "Software\Linker\Server"
SectionEnd
