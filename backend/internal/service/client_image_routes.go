package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// clientImageModelSpec describes an image model family's client-facing contract
// (protocol, capabilities, limits, and declarative parameters).
// Adding new image providers/families (e.g. Seedream, Flux, Gemini Image) only
// requires adding a matcher branch here while keeping the client UI declarative.
type clientImageModelSpec struct {
	protocol        string
	transport       string
	providerDisplay string
	displayName     string
	inputKinds      []string
	outputKinds     []string
	uploads         bool
	vision          bool
	referenceImages int64
	fileBytes       int64
	parameters      []ClientModelParameter
	defaultPriority int
}

const clientImageMaxReferenceFileBytes int64 = 16 * 1024 * 1024

func clientImageFloatPtr(v float64) *float64 { return &v }

func clientImageRawJSON(v any) json.RawMessage {
	raw, _ := json.Marshal(v)
	return raw
}

func gptImageModelParameters() []ClientModelParameter {
	return []ClientModelParameter{
		{
			Name:     "size",
			Label:    "Size",
			Editable: true,
			Type:     "enum",
			Default:  clientImageRawJSON("1024x1024"),
			Options: []ClientParameterOption{
				{Value: "1024x1024", Label: "1024×1024 (1:1)"},
				{Value: "1024x1536", Label: "1024×1536 (2:3)"},
				{Value: "1536x1024", Label: "1536×1024 (3:2)"},
				{Value: "auto", Label: "Auto"},
			},
		},
		{
			Name:     "background",
			Label:    "Background",
			Editable: true,
			Type:     "enum",
			Default:  clientImageRawJSON("auto"),
			Options: []ClientParameterOption{
				{Value: "auto", Label: "Auto"},
				{Value: "transparent", Label: "Transparent"},
				{Value: "opaque", Label: "Opaque"},
			},
		},
		{
			Name:     "output_format",
			Label:    "Format",
			Editable: true,
			Type:     "enum",
			Default:  clientImageRawJSON("png"),
			Options: []ClientParameterOption{
				{Value: "png", Label: "PNG"},
				{Value: "webp", Label: "WebP"},
				{Value: "jpeg", Label: "JPEG"},
			},
		},
		{
			Name:     "n",
			Label:    "Count",
			Editable: true,
			Type:     "integer",
			Default:  clientImageRawJSON(1),
			Minimum:  clientImageFloatPtr(1),
			Maximum:  clientImageFloatPtr(4),
			Step:     clientImageFloatPtr(1),
		},
	}
}

func formatGPTImageDisplayName(modelID string) string {
	lower := strings.ToLower(strings.TrimSpace(modelID))
	switch lower {
	case "gpt-image-2":
		return "GPT Image 2"
	case "gpt-image-2.5":
		return "GPT Image 2.5"
	case "gpt-image-2.5-flare":
		return "GPT Image 2.5 Flare"
	case "gpt-image-1.5":
		return "GPT Image 1.5"
	case "gpt-image-1":
		return "GPT Image 1"
	case "gpt-image-1-mini":
		return "GPT Image 1 Mini"
	default:
		trimmed := strings.TrimPrefix(lower, "gpt-image-")
		if trimmed == "" || trimmed == lower {
			return modelID
		}
		parts := strings.Split(trimmed, "-")
		for i, part := range parts {
			if len(part) > 0 {
				parts[i] = strings.ToUpper(part[:1]) + part[1:]
			}
		}
		return "GPT Image " + strings.Join(parts, " ")
	}
}

func resolveClientImageModelSpec(platform, modelID string) (clientImageModelSpec, bool) {
	id := strings.TrimSpace(modelID)
	if id == "" || strings.Contains(id, "*") || !clientIdentifier.MatchString(id) {
		return clientImageModelSpec{}, false
	}
	if platform != PlatformOpenAI {
		return clientImageModelSpec{}, false
	}
	if IsGPTImageGenerationModel(id) {
		priority := 50
		switch strings.ToLower(id) {
		case "gpt-image-2":
			priority = 10
		case "gpt-image-2.5":
			priority = 20
		case "gpt-image-2.5-flare":
			priority = 30
		case "gpt-image-1.5":
			priority = 40
		}
		return clientImageModelSpec{
			protocol:        "images",
			transport:       "json",
			providerDisplay: "OpenAI",
			displayName:     formatGPTImageDisplayName(id),
			inputKinds:      []string{"text", "image"},
			outputKinds:     []string{"image"},
			uploads:         true,
			vision:          true,
			referenceImages: 4,
			fileBytes:       clientImageMaxReferenceFileBytes,
			parameters:      gptImageModelParameters(),
			defaultPriority: priority,
		}, true
	}
	return clientImageModelSpec{}, false
}

func buildDiscoveredImageRoute(routeID, modelID string, spec clientImageModelSpec) ClientModelRoute {
	route := ClientModelRoute{
		RouteID:         routeID,
		DisplayName:     spec.displayName,
		ProviderDisplay: spec.providerDisplay,
		Purposes:        []string{"image"},
		Operation:       "image",
		Protocol:        spec.protocol,
		Transport:       spec.transport,
		InputKinds:      append([]string(nil), spec.inputKinds...),
		OutputKinds:     append([]string(nil), spec.outputKinds...),
		Parameters:      spec.parameters,
		Prices:          []json.RawMessage{},
	}
	route.Target.Kind = "model"
	route.Target.ModelID = modelID
	route.Availability.Status = "available"
	route.Capabilities.Uploads = spec.uploads
	route.Capabilities.Vision = spec.vision
	refLimit := spec.referenceImages
	fileLimit := spec.fileBytes
	route.Limits.ReferenceImages = &refLimit
	route.Limits.FileBytes = &fileLimit
	return route
}

type discoveredImageRouteEntry struct {
	route      ClientModelRoute
	candidates []clientRouteCandidate
	priority   int
}

// discoverImageRoutes surfaces image models configured on active user-accessible
// groups with AllowImageGeneration enabled, without requiring manual edits to
// autodesign_client_configuration_v1. Explicitly published image routes take
// precedence for the same modelId.
func (s *ClientConfigurationService) discoverImageRoutes(
	ctx context.Context,
	allowed map[int64]Group,
	accountCache map[string][]Account,
	seenRouteIDs map[string]bool,
	seenImageModels map[string]bool,
) ([]discoveredImageRouteEntry, error) {
	imageGroups := make([]Group, 0)
	for _, group := range allowed {
		if group.Status == StatusActive && group.AllowImageGeneration {
			imageGroups = append(imageGroups, group)
		}
	}
	if len(imageGroups) == 0 {
		return nil, nil
	}
	sort.Slice(imageGroups, func(i, j int) bool { return imageGroups[i].ID < imageGroups[j].ID })

	byModel := make(map[string]*discoveredImageRouteEntry)
	for _, group := range imageGroups {
		groupID := group.ID
		cacheKey := fmt.Sprintf("%d/%s", groupID, group.Platform)
		accounts, cached := accountCache[cacheKey]
		if !cached {
			var err error
			accounts, err = s.accounts.ListModelAvailabilityCandidates(ctx, &groupID, []string{group.Platform}, false)
			if err != nil {
				return nil, err
			}
			accountCache[cacheKey] = accounts
		}

		groupModels := make(map[string][]clientAccountModelBinding)
		for i := range accounts {
			account := &accounts[i]
			if !account.IsActive() || !account.Schedulable || account.Platform != group.Platform {
				continue
			}
			mapping := account.GetModelMapping()
			if len(mapping) == 0 {
				continue
			}
			for publicModel, upstreamModel := range mapping {
				modelID := strings.TrimSpace(publicModel)
				if modelID == "" || seenImageModels[strings.ToLower(modelID)] {
					continue
				}
				if group.ModelAllowlistEnabled() && !group.ModelAllowlist.Allows(modelID) {
					continue
				}
				if _, ok := resolveClientImageModelSpec(group.Platform, modelID); !ok {
					continue
				}
				resolvedUpstream := strings.TrimSpace(upstreamModel)
				if resolvedUpstream == "" {
					resolvedUpstream = modelID
				}
				if !clientLabel(resolvedUpstream) {
					continue
				}
				groupModels[modelID] = append(groupModels[modelID], clientAccountModelBinding{
					AccountID:       account.ID,
					AccountPlatform: account.Platform,
					InputModel:      modelID,
					UpstreamModel:   resolvedUpstream,
				})
			}
		}

		modelIDs := make([]string, 0, len(groupModels))
		for modelID := range groupModels {
			modelIDs = append(modelIDs, modelID)
		}
		sort.Strings(modelIDs)

		for _, modelID := range modelIDs {
			spec, ok := resolveClientImageModelSpec(group.Platform, modelID)
			if !ok {
				continue
			}
			accountMappings := groupModels[modelID]
			sort.Slice(accountMappings, func(i, j int) bool {
				if accountMappings[i].AccountID != accountMappings[j].AccountID {
					return accountMappings[i].AccountID < accountMappings[j].AccountID
				}
				return accountMappings[i].AccountPlatform < accountMappings[j].AccountPlatform
			})
			candidate := clientRouteCandidate{
				GroupID:         group.ID,
				Platform:        group.Platform,
				GroupPlatform:   group.Platform,
				AccountMappings: accountMappings,
			}
			lowerModel := strings.ToLower(modelID)
			entry, exists := byModel[lowerModel]
			if !exists {
				routeID := modelID
				if seenRouteIDs[routeID] {
					routeID = "image-" + modelID
					if seenRouteIDs[routeID] {
						continue
					}
				}
				seenRouteIDs[routeID] = true
				entry = &discoveredImageRouteEntry{
					route:    buildDiscoveredImageRoute(routeID, modelID, spec),
					priority: spec.defaultPriority,
				}
				byModel[lowerModel] = entry
			}
			entry.candidates = append(entry.candidates, candidate)
		}
	}

	entries := make([]discoveredImageRouteEntry, 0, len(byModel))
	for _, entry := range byModel {
		entries = append(entries, *entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].priority != entries[j].priority {
			return entries[i].priority < entries[j].priority
		}
		return entries[i].route.RouteID < entries[j].route.RouteID
	})
	return entries, nil
}
