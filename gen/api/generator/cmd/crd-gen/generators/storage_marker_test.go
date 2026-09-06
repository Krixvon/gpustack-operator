package generators

import (
	"fmt"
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

func TestStorageObjectItemPreservationOptIn(t *testing.T) {
	pkg := &types.Package{Name: "v1alpha1", Path: "example.test/api/v1alpha1", Comments: []string{
		"+groupName=storage.gpustack.ai", "+versionName=v1alpha1",
	}}
	child := &types.Type{
		Name: types.Name{Package: pkg.Path, Name: "Item"}, Kind: types.Struct,
		Members: []types.Member{{Name: "Known", Type: types.String, Tags: `json:"known"`}},
	}
	for _, itemType := range []*types.Type{child, types.String} {
		for _, preserve := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-%v", itemType.Name.Name, preserve), func(t *testing.T) {
				member := types.Member{Name: "Items", Type: &types.Type{Kind: types.Slice, Elem: itemType}, Tags: `json:"items"`}
				if preserve {
					member.CommentLines = []string{"+k8s:validation:preserveUnknownItemFields"}
				}
				obj := &types.Type{
					Name: types.Name{Package: pkg.Path, Name: "Example"}, Kind: types.Struct,
					CommentLines: []string{`+k8s:crd-gen:resource:scope="Namespaced"`}, Members: []types.Member{member},
				}
				generated := reflectType(pkg, obj)
				if generated == nil {
					t.Fatal("no schema")
				}
				root := generated.Spec.Versions[0].Schema.OpenAPIV3Schema
				array := root.Properties["items"]
				if root.XPreserveUnknownFields != nil || array.XPreserveUnknownFields != nil || array.Items == nil || array.Items.Schema == nil {
					t.Fatal("preservation leaked outside item")
				}
				flag := array.Items.Schema.XPreserveUnknownFields
				if (flag != nil && *flag) != (preserve && itemType == child) {
					t.Fatal("invalid item preservation")
				}
			})
		}
	}
}
