package main

import (
	"embed"
	"log"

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
	title := "LANParty"
	if version.Version != "" && version.Version != "dev" {
		title = "LANParty " + version.Version
	}
	err := wails.Run(&options.App{
		Title:     title,
		Width:     1080,
		Height:    760,
		MinWidth:  860,
		MinHeight: 620,
		AssetServer: &assetserver.Options{
			Assets: assets,
		},
		BackgroundColour: options.NewRGB(18, 24, 32),
		OnStartup:        app.startup,
		OnBeforeClose:    app.beforeClose,
		OnShutdown:       app.shutdown,
		Mac: &mac.Options{
			TitleBar: mac.TitleBarDefault(),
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
