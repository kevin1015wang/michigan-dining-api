package main

import (
	"flag"
	"strings"
	"sync"

	"github.com/MichiganDiningAPI/api/mdining/mdiningscraper"
	dc "github.com/MichiganDiningAPI/db/dynamoclient"
	"github.com/MichiganDiningAPI/internal/processing/mdiningprocessing"
	util "github.com/MichiganDiningAPI/internal/util/containers"
	"github.com/golang/glog"
	"github.com/golang/protobuf/proto"
)

var only = flag.String("only", "", "Scrape only locations whose URL path contains this text (e.g. wolverine-village-dining-hall). Skips writing Foods, since food rows combine every location's matches and a partial run would drop the others.")

func main() {
	flag.Parse()

	locations := mdiningscraper.Locations
	if *only != "" {
		locations = nil
		for _, loc := range mdiningscraper.Locations {
			if strings.Contains(loc.URLPath, *only) {
				locations = append(locations, loc)
			}
		}
		if len(locations) == 0 {
			glog.Fatalf("No location URL path contains %q", *only)
		}
		glog.Infof("Scraping only %d location(s) matching %q", len(locations), *only)
	}

	scraper, err := mdiningscraper.New()
	if err != nil {
		glog.Fatalf("Failed to start scraper %s", err)
	}
	defer scraper.Close()

	dynamoclient := dc.New()
	dynamoclient.CreateTablesIfNotExists()

	diningHalls, menus, err := scraper.FetchLocations(locations)
	if err != nil {
		glog.Fatalf("Failed to scrape dining halls and menus %s", err)
	}

	diningHallsList := util.AsSliceType(diningHalls.DiningHalls, []proto.Message{}).([]proto.Message)
	dynamoclient.PutProtoBatch(&dc.DiningHallsTableName, diningHallsList)

	menusProtoSlice := util.AsSliceType(menus, []proto.Message{}).([]proto.Message)
	glog.Infof("Menus count: %d", len(menusProtoSlice))

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		dynamoclient.PutProtoBatch(&dc.MenuTableName, menusProtoSlice)
		wg.Done()
	}()
	foodsSlice, err := mdiningprocessing.MenusToFoods(&menusProtoSlice)
	if *only != "" {
		glog.Infof("Skipping Foods write for a partial (-only) run")
	} else if err != nil {
		glog.Warningf("Could not convert menus to foods %s", err)
	} else {
		wg.Add(1)
		go func() {
			dynamoclient.PutProtoBatch(&dc.FoodTableName, foodsSlice)
			wg.Done()
		}()
	}
	wg.Wait()
}
