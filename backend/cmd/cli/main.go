package main

import (
"fmt"
"os"
)

func main() {
fmt.Println("SecureFlow-X CLI")
if len(os.Args) < 2 {
fmt.Println("Usage: secureflow-cli <command>")
os.Exit(1)
}
fmt.Println("Command:", os.Args[1])
}
