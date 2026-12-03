@echo off
rem ---------------------------------------------------------------------------------------------------------------
rem Starts p2pChordKVStore instances described by a cluster config file (see config\cluster.properties).
rem
rem   bin\chord.cmd <config-file>                cluster mode: start every instance of the config whose host is
rem                                              this machine, each in its own JVM, and supervise them (Ctrl+C stops all)
rem   bin\chord.cmd <config-file> <instance-id>  start a single instance (e.g. one per machine of a multi-host cluster)
rem
rem Environment (optional):
rem   JAVA_HOME        JDK/JRE to use (default: java on the PATH); Java 17+ required
rem   JAVA_OPTS        extra options for the launched JVM
rem   CHORD_CLASSPATH  jar or classes directory to run (default: target\p2pChordKVStore-*.jar, else target\classes)
rem ---------------------------------------------------------------------------------------------------------------
setlocal EnableExtensions DisableDelayedExpansion

if "%~1"=="" goto usage_error
if /I "%~1"=="-h" goto usage
if /I "%~1"=="--help" goto usage
if "%~1"=="/?" goto usage
if not "%~3"=="" goto usage_error

set "CONFIG=%~1"
set "INSTANCE=%~2"
if not exist "%CONFIG%" goto config_missing

for %%I in ("%~dp0..") do set "PROJECT_DIR=%%~fI"

set "CP=%CHORD_CLASSPATH%"
if not defined CP for %%F in ("%PROJECT_DIR%\target\p2pChordKVStore-*.jar") do set "CP=%%~fF"
if not defined CP if exist "%PROJECT_DIR%\target\classes\" set "CP=%PROJECT_DIR%\target\classes"
if not defined CP goto no_build

set "JAVA_EXE=java"
if defined JAVA_HOME set "JAVA_EXE=%JAVA_HOME%\bin\java.exe"

if defined INSTANCE goto run_node
"%JAVA_EXE%" %JAVA_OPTS% -cp "%CP%" com.p2p.chord.Application cluster --config "%CONFIG%"
exit /b %ERRORLEVEL%

:run_node
"%JAVA_EXE%" %JAVA_OPTS% -cp "%CP%" com.p2p.chord.Application node --config "%CONFIG%" --id "%INSTANCE%"
exit /b %ERRORLEVEL%

:config_missing
echo error: config file not found: "%CONFIG%" 1>&2
exit /b 2

:no_build
echo error: no build found under "%PROJECT_DIR%\target" - run 'mvn package' first 1>&2
exit /b 2

:usage
call :print_usage
exit /b 0

:usage_error
call :print_usage 1>&2
exit /b 2

:print_usage
echo Starts p2pChordKVStore instances described by a cluster config file (see config\cluster.properties).
echo.
echo   bin\chord.cmd ^<config-file^>                cluster mode: start every instance of the config whose host is
echo                                              this machine, each in its own JVM, and supervise them (Ctrl+C stops all)
echo   bin\chord.cmd ^<config-file^> ^<instance-id^>  start a single instance (e.g. one per machine of a multi-host cluster)
echo.
echo Environment (optional):
echo   JAVA_HOME        JDK/JRE to use (default: java on the PATH); Java 17+ required
echo   JAVA_OPTS        extra options for the launched JVM
echo   CHORD_CLASSPATH  jar or classes directory to run (default: target\p2pChordKVStore-*.jar, else target\classes)
goto :eof
