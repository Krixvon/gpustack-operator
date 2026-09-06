package generators

import (
	"testing"

	"k8s.io/gengo/types"
)

func TestStorageRootPreservationOptIn(t *testing.T) {
	pkg := &types.Package{Name: "v1alpha1", Path: "example.test/api/v1alpha1", Comments: []string{
		"+groupName=storage.gpustack.ai", "+versionName=v1alpha1",
	}}
	for _, preserve := range []bool{false, true} {
		comments := []string{`+k8s:crd-gen:resource:scope="Namespaced"`}
		if preserve {
			comments = append(comments, "+k8s:crd-gen:preserveUnknownFields")
		}
		obj := &types.Type{Name: types.Name{Package: pkg.Path, Name: "Example"}, Kind: types.Struct, CommentLines: comments}
		child := &types.Type{
			Name: types.Name{Package: pkg.Path, Name: "Child"}, Kind: types.Struct,
			Members: []types.Member{{Name: "Known", Type: types.String, Tags: `json:"known"`}},
		}
		member := types.Member{Name: "Spec", Type: child, Tags: `json:"spec"`}
		if preserve {
			member.CommentLines = []string{"+k8s:validation:preserveUnknownFields"}
		}
		obj.Members = []types.Member{member}
		generated := reflectType(pkg, obj)
		if generated == nil {
			t.Fatal("no CRD generated")
		}
		flag := generated.Spec.Versions[0].Schema.OpenAPIV3Schema.XPreserveUnknownFields
		if (flag != nil && *flag) != preserve {
			t.Fatalf("preserve=%v got=%v", preserve, flag)
		}
		nested := generated.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].XPreserveUnknownFields
		if (nested != nil && *nested) != preserve {
			t.Fatalf("nested preservation=%v got=%v", preserve, nested)
		}
	}
}
