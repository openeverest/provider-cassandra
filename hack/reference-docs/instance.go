package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	common "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

const (
	coreModule      = "github.com/openeverest/openeverest/v2"
	instanceCRDFile = "config/crd/bases/core.openeverest.io_instances.yaml"
)

// instanceCRDPath is the Instance CRD of the OpenEverest core module the
// provider is built against, so the reference lists the fields of that version.
func instanceCRDPath() (string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", coreModule).Output()
	if err != nil {
		return "", fmt.Errorf("locating %s: %w", coreModule, err)
	}
	return filepath.Join(strings.TrimSpace(string(out)), filepath.FromSlash(instanceCRDFile)), nil
}

// loadInstanceSpec returns the schema of spec in the Instance CRD.
func loadInstanceSpec(path string) (*apiextensionsv1.JSONSchemaProps, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for _, v := range crd.Spec.Versions {
		if !v.Served || v.Schema == nil || v.Schema.OpenAPIV3Schema == nil {
			continue
		}
		if spec, ok := v.Schema.OpenAPIV3Schema.Properties["spec"]; ok {
			return &spec, nil
		}
	}
	return nil, fmt.Errorf("%s: no spec schema in a served version", path)
}

// edit applies fn to the schema at path below s, a list of property names
// and "[]" for array items. It does nothing if the path does not exist.
func edit(s *apiextensionsv1.JSONSchemaProps, path []string, fn func(*apiextensionsv1.JSONSchemaProps)) {
	if len(path) == 0 {
		fn(s)
		return
	}
	if path[0] == "[]" {
		if s.Items != nil && s.Items.Schema != nil {
			edit(s.Items.Schema, path[1:], fn)
		}
		return
	}
	p, ok := s.Properties[path[0]]
	if !ok {
		return
	}
	edit(&p, path[1:], fn)
	s.Properties[path[0]] = p
}

// splice replaces the open object the core API leaves for provider-defined
// values, such as spec.parameters, with the provider's schema. The core's
// description of the field stays.
func splice(field *apiextensionsv1.JSONSchemaProps, schema *common.ParametersSchema) {
	if !hasFields(schema) {
		return
	}
	s := schema.OpenAPIV3Schema
	field.Type = "object"
	field.Properties = s.Properties
	field.Required = s.Required
	field.XValidations = s.XValidations
	field.XPreserveUnknownFields = nil
	field.AdditionalProperties = nil
}

// restrict limits a string field to the given values.
func restrict(field *apiextensionsv1.JSONSchemaProps, values ...string) {
	field.Enum = nil
	for _, v := range values {
		raw, _ := json.Marshal(v)
		field.Enum = append(field.Enum, apiextensionsv1.JSON{Raw: raw})
	}
	if len(values) == 1 {
		field.Default = &apiextensionsv1.JSON{Raw: mustJSON(values[0])}
	}
}

func mustJSON(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return raw
}

// Where the core API takes values the provider defines, as paths in spec.
const (
	schedulesParameters = "spec.backup.storages[].schedules[].parameters"
	pitrParameters      = "spec.backup.storages[].pitr.parameters"
)

// instanceSections renders everything an Instance exposes under spec: the
// fields of the core API, with the provider's own schemas in the places the
// core leaves open, once for the Instance, once per topology and once per
// component.
func instanceSections(provider *corev1alpha1.Provider, classes []backupv1alpha1.BackupClass, instanceSpec *apiextensionsv1.JSONSchemaProps) []section {
	spec := provider.Spec
	main := instanceSpec.DeepCopy()

	topology := main.Properties["topology"]
	components := main.Properties["components"]
	delete(main.Properties, "topology")
	delete(main.Properties, "components")

	// The Provider decides which releases an Instance can name.
	edit(main, []string{"version"}, func(f *apiextensionsv1.JSONSchemaProps) {
		var names []string
		for _, v := range spec.Versions {
			names = append(names, v.Name)
		}
		if len(names) == 0 {
			return
		}
		restrict(f, names...)
		if spec.DefaultVersion != "" {
			f.Default = &apiextensionsv1.JSON{Raw: mustJSON(spec.DefaultVersion)}
		}
	})
	edit(main, []string{"providerRef", "name"}, func(f *apiextensionsv1.JSONSchemaProps) {
		restrict(f, provider.Name)
	})

	strict := []string{"spec.parameters"}
	edit(main, []string{"parameters"}, func(f *apiextensionsv1.JSONSchemaProps) { splice(f, spec.ParametersSchema) })
	if len(classes) > 0 {
		// An Instance names one BackupClass, so its schedules take that
		// class's schema. With several, the first stands for them all.
		class := classes[0]
		edit(main, []string{"backup", "storages", "[]", "schedules", "[]", "parameters"}, func(f *apiextensionsv1.JSONSchemaProps) {
			splice(f, &class.Spec.ParametersSchema)
		})
		if pm := class.Spec.ProviderManaged; pm != nil {
			edit(main, []string{"backup", "storages", "[]", "pitr", "parameters"}, func(f *apiextensionsv1.JSONSchemaProps) {
				splice(f, pm.PITRParametersSchema)
			})
		}
		strict = append(strict, schedulesParameters, pitrParameters)
	}

	out := []section{{
		title:  "Instance",
		where:  "`spec` of an Instance, without its topology and components, which follow",
		schema: main,
		prefix: "spec.",
		strict: strict,
	}}

	for _, name := range sortedKeys(spec.Topologies) {
		t := topology.DeepCopy()
		edit(t, []string{"type"}, func(f *apiextensionsv1.JSONSchemaProps) { restrict(f, name) })
		edit(t, []string{"parameters"}, func(f *apiextensionsv1.JSONSchemaProps) { splice(f, spec.Topologies[name].ParametersSchema) })
		out = append(out, section{
			title:  fmt.Sprintf("Topology %s", name),
			where:  fmt.Sprintf("`spec.topology` of an Instance with `spec.topology.type: %s`", name),
			schema: t,
			prefix: "spec.topology.",
			strict: []string{"spec.topology.parameters"},
		})
	}

	if components.AdditionalProperties != nil && components.AdditionalProperties.Schema != nil {
		// Every component has the same fields, so they are listed once; the
		// component sections add what the provider defines for each.
		out = append(out, section{
			title:  "Component fields",
			where:  "`spec.components.<name>` of an Instance, for every component the topology has",
			schema: components.AdditionalProperties.Schema.DeepCopy(),
			prefix: "spec.components.<name>.",
		})
		parameters := components.AdditionalProperties.Schema.Properties["parameters"]
		for _, name := range sortedKeys(spec.Components) {
			c := spec.Components[name]
			p := parameters.DeepCopy()
			splice(p, c.ParametersSchema)
			prefix := fmt.Sprintf("spec.components.%s.", name)
			out = append(out, section{
				title:  fmt.Sprintf("Component %s (%s)", name, c.Type),
				where:  fmt.Sprintf("`spec.components.%s` of an Instance, whose `type` is `%s`", name, c.Type),
				schema: &apiextensionsv1.JSONSchemaProps{Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{"parameters": *p}},
				prefix: prefix,
				strict: []string{prefix + "parameters"},
			})
		}
	}
	return out
}
