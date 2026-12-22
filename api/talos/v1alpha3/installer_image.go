/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package v1alpha3 contains API Schema definitions for the talos v1alpha3 API group.
// +kubebuilder:object:generate=true
// +kubebuilder:ac:generate=true
// +groupName=talos.vitistack.io
package v1alpha3

// Ref is the image factory installer image of i for the schematic at the OS
// version, e.g. factory.example/nocloud-installer/<schematicID>:v1.14.2.
func (i InstallerImage) Ref(schematicID, osVersion string) string {
	return i.Factory + "/" + i.Platform + "-installer/" + schematicID + ":" + osVersion
}

// InstallerExtensions are the extensions baked into the installer of a
// Machine of the machine class: the image's, then the class's.
func (s TalosConfigTemplateSpec) InstallerExtensions(className string) []string {
	class := s.MachineClasses[className].Extensions
	extensions := make([]string, 0, len(s.Image.Extensions)+len(class))
	extensions = append(extensions, s.Image.Extensions...)
	return append(extensions, class...)
}
