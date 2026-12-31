# MaxCompute ODBC Driver - Installation Without WiX

## Manual Installation Instructions

Use this guide when you already have the built driver DLLs (a source build or an unzipped [Release](https://github.com/aliyun/alibabacloud-maxcompute-odbc-driver/releases) package) and do not want to run the MSI. If you can use the MSI, prefer it: see [README.md](README.md#installation-windows).

> **Do not run `regsvr32`.** This driver is a plain ODBC driver, not a COM server, and does not export `DllRegisterServer`. `regsvr32 maxcompute_odbc.dll` fails with "找不到入口点 DLLRegisterServer".

### Step 1: Copy Required Files (x64)

1. Copy the following files from `out\build\x64-Release\bin\Release\` (or from the Release package) to `C:\Windows\System32\`:
   - `maxcompute_odbc.dll`
   - `libcrypto-3-x64.dll`
   - `libssl-3-x64.dll`
   - `libprotobuf.dll`
   - `pugixml.dll`
   - `zlib1.dll`

   The MSI and `scripts\install_dev_driver.bat` install to the same directory and copy the same set of files.

### Step 2: Add Registry Entries

Registering an ODBC driver is registry-only. Open Windows Registry Editor (`regedit`, as Administrator) and add:

`HKLM\SOFTWARE\ODBC\ODBCINST.INI\MaxCompute ODBC Driver`
- `Driver` = `C:\Windows\System32\maxcompute_odbc.dll`
- `DriverODBCVer` = `03.80`

`HKLM\SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers`
- `MaxCompute ODBC Driver` = `Installed`

(Optional) The same fields the older manual guide listed are accepted too: `Setup`, `APILevel=2`, `ConnectFunctions=YYN`, `FileUsage=0`, `SQLLevel=1`.

From an elevated Command Prompt the same thing is:

```cmd
reg add "HKLM\SOFTWARE\ODBC\ODBCINST.INI\MaxCompute ODBC Driver" /v Driver /t REG_SZ /d "C:\Windows\System32\maxcompute_odbc.dll" /f
reg add "HKLM\SOFTWARE\ODBC\ODBCINST.INI\MaxCompute ODBC Driver" /v DriverODBCVer /t REG_SZ /d "03.80" /f
reg add "HKLM\SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers" /v "MaxCompute ODBC Driver" /t REG_SZ /d "Installed" /f
```

### Step 3: Verify

1. Open **ODBC Data Sources (64-bit)** and confirm **MaxCompute ODBC Driver** is on the **Drivers** tab.
2. The driver has no DSN configuration dialog. Connect with a connection string, or (if you created one) the sample DSN `MaxComputeTestDSN`. See [README.md](README.md#connection-parameters) for the parameters.

## Manual Uninstallation

1. Remove the registry keys `HKLM\SOFTWARE\ODBC\ODBCINST.INI\MaxCompute ODBC Driver` and the `MaxCompute ODBC Driver` value under `HKLM\SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers`.
2. Delete the DLL files listed in Step 1 from `C:\Windows\System32\`.
3. Remove any DSN you created.

No `regsvr32 /u` step is needed.

## Installing WiX Toolset for MSI Creation

To generate the MSI installer, install WiX Toolset:

1. Using Chocolatey (recommended):
   ```
   choco install wixtoolset
   ```

2. Or download from: https://wixtoolset.org/releases/

3. After installation, run the build script:
   ```
   scripts\build_installer.bat
   ```

This will create `MaxCompute_ODBC_Driver.msi` that can be distributed and installed on other systems.
