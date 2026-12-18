@echo off
rem Opens a window that watches your jobs on the cluster: why pending jobs wait and
rem when they are expected to start, how far running jobs are.
rem
rem Double-click it, or put a shortcut to it on the desktop. Arguments go to
rem "imod-hpc watch", for example:
rem     imod-hpc-watch 316551 316552 --interval 60 --until-done
rem
rem It runs imod-hpc from the pixi environment of this repository. With imod-hpc
rem installed in an environment of your own, run "imod-hpc watch --window" there.
pixi run --manifest-path "%~dp0..\pixi.toml" imod-hpc watch --window %*
if errorlevel 1 pause
