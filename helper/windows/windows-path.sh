for dir in /mnt/c/Windows/System32 /mnt/c/Windows /mnt/c/Windows/System32/WindowsPowerShell/v1.0; do
  case ":$PATH:" in *":$dir:"*) ;; *) [ ! -d "$dir" ] || PATH="$PATH:$dir" ;; esac
done
unset dir
