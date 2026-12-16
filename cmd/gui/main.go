package main

import (
	"embed"
	"log"
	"os"

	"github.com/ljyloi/lanparty/internal/version"
	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"
	"github.com/wailsapp/wails/v2/pkg/options/mac"
)

//go:embed all:frontend/dist
var assets embed.FS

func main() {
	app := NewApp()
	startMinimized := app.setInitialLaunchArgs(os.Args[1:])
	title := "LANParty"
	if version.Version != "" && version.Version != "dev" {
		title = "LANParty " + version.Version
	}
	err := wails.Run(&options.App{
		Title:       title,
		Width:       1240,
		Height:      800,
		MinWidth:    960,
		MinHeight:   660,
		StartHidden: startMinimized,
		AssetServer: &assetserver.Options{
			Assets: assets,
		},
		BackgroundColour: options.NewRGB(15, 19, 26),
		OnStartup:        app.startup,
		OnBeforeClose:    app.beforeClose,
		OnShutdown:       app.shutdown,
		SingleInstanceLock: &options.SingleInstanceLock{
			UniqueId:               "io.github.ljyloi.lanparty.desktop.v1",
			OnSecondInstanceLaunch: app.handleSecondInstance,
		},
		DragAndDrop: &options.DragAndDrop{
			EnableFileDrop:     true,
			DisableWebViewDrop: true,
			CSSDropProperty:    "--wails-drop-target",
			CSSDropValue:       "drop",
		},
		Mac: &mac.Options{
			TitleBar:  mac.TitleBarDefault(),
			OnUrlOpen: app.handleOpenURL,
			About: &mac.AboutInfo{
				Title:   "LANParty",
				Message: "Virtual LAN P2P Gaming Workbench (" + version.String() + ")",
			},
		},
		Bind: []interface{}{
			app,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}
