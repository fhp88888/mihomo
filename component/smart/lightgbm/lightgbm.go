// Package lightgbm keeps the LightGBM configuration surface for config and
// updater compatibility. Beta Smart does not load or use the model.
package lightgbm

var lgbmUrl string

func SetLgbmUrl(newUrl string) {
	lgbmUrl = newUrl
}

func LgbmUrl() string {
	return lgbmUrl
}

func GetModelDownloadURL() string {
	return "https://github.com/vernesong/mihomo/releases/download/LightGBM-Model/Model.bin"
}

// ReloadModel is called by the model updater. Beta never loads a model, so
// there is nothing to reload; previously this returned early for the same reason.
func ReloadModel() {}
