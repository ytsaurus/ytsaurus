package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/gob"
	"fmt"
	"net/http"
	"slices"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
	bac_lib "go.ytsaurus.tech/yt/microservices/bulk_acl_checker/lib_go"
	"go.ytsaurus.tech/yt/microservices/lib/go/ytmsvc"
	"go.ytsaurus.tech/yt/microservices/lib/go/ytmsvc/cypresspath"
)

type Subjects []string

type ACL []yt.ACE

type CompressedACL map[int]Subjects

func Hash(acl CompressedACL) string {
	type aclEntry struct {
		Index    int
		Subjects Subjects
	}
	entries := make([]aclEntry, 0, len(acl))
	for index, subjects := range acl {
		sortedSubjects := slices.Clone(subjects)
		slices.Sort(sortedSubjects)
		entries = append(entries, aclEntry{Index: index, Subjects: sortedSubjects})
	}
	slices.SortFunc(entries, func(a, b aclEntry) int {
		return cmp.Compare(a.Index, b.Index)
	})

	var b bytes.Buffer
	ytmsvc.Must0(gob.NewEncoder(&b).Encode(entries))
	return b.String()
}

type CompressedACLValue struct {
	Action          yt.SecurityAction
	InheritanceMode string
}

type ACLDumpMap map[string]*ACLDump

type ACLDump struct {
	Paths    ACLDumpMap
	ReadACL  CompressedACL
	WriteACL CompressedACL
}

func (dump *ACLDump) GetACL(permission yt.Permission) CompressedACL {
	switch permission {
	case yt.PermissionRead:
		return dump.ReadACL
	case yt.PermissionWrite:
		return dump.WriteACL
	default:
		panic(fmt.Sprintf("unexpected permission %q", permission))
	}
}

var indexToACLArr = []CompressedACLValue{
	{yt.ActionAllow, yt.InheritanceModeObjectOnly},
	{yt.ActionAllow, yt.InheritanceModeObjectAndDescendants},
	{yt.ActionAllow, yt.InheritanceModeDescendantsOnly},
	{yt.ActionAllow, yt.InheritanceModeImmediateDescendantsOnly},
	{yt.ActionDeny, yt.InheritanceModeObjectOnly},
	{yt.ActionDeny, yt.InheritanceModeObjectAndDescendants},
	{yt.ActionDeny, yt.InheritanceModeDescendantsOnly},
	{yt.ActionDeny, yt.InheritanceModeImmediateDescendantsOnly},
}

var aclToIndexMap = func() map[CompressedACLValue]int {
	result := make(map[CompressedACLValue]int)
	for index, value := range indexToACLArr {
		result[value] = index
	}
	return result
}()

var inheritanceModeEvolutionMap = func() map[yt.InheritanceMode]yt.InheritanceMode {
	result := make(map[yt.InheritanceMode]yt.InheritanceMode)
	result[yt.InheritanceModeObjectOnly] = yt.InheritanceModeNone
	result[yt.InheritanceModeObjectAndDescendants] = yt.InheritanceModeObjectAndDescendants
	result[yt.InheritanceModeDescendantsOnly] = yt.InheritanceModeObjectAndDescendants
	result[yt.InheritanceModeImmediateDescendantsOnly] = yt.InheritanceModeObjectOnly
	return result
}()

func IndexToACL(index int) (yt.SecurityAction, yt.InheritanceMode) {
	if index < 0 || index >= len(indexToACLArr) {
		return yt.ActionDeny, yt.InheritanceModeNone
	}
	value := indexToACLArr[index]
	return value.Action, value.InheritanceMode
}

func ACLToIndex(action yt.SecurityAction, inheritanceMode yt.InheritanceMode) int {
	result, ok := aclToIndexMap[CompressedACLValue{action, inheritanceMode}]
	if !ok {
		return -1
	}
	return result
}

func evoluteInheritanceMode(inheritanceModeEvolutionMap map[yt.InheritanceMode]yt.InheritanceMode, inheritanceMode yt.InheritanceMode) yt.InheritanceMode {
	return inheritanceModeEvolutionMap[inheritanceMode]
}

func CheckCompressedACLLocal(groups Groups, acl CompressedACL) (result yt.SecurityAction) {
	if subjects, ok := acl[4]; ok { //4->{yt.ActionDeny, yt.InheritanceModeObjectOnly},
		for _, subject := range subjects {
			if _, ok = groups[subject]; ok {
				return yt.ActionDeny
			}
		}
	}
	if subjects, ok := acl[5]; ok { //5->{yt.ActionDeny, yt.InheritanceModeObjectAndDescendants}
		for _, subject := range subjects {
			if _, ok = groups[subject]; ok {
				return yt.ActionDeny
			}
		}
	}
	if subjects, ok := acl[0]; ok { //0->{yt.ActionAllow, yt.InheritanceModeObjectOnly}
		for _, subject := range subjects {
			if _, ok = groups[subject]; ok {
				return yt.ActionAllow
			}
		}
	}
	if subjects, ok := acl[1]; ok { //1->{yt.ActionAllow, yt.InheritanceModeObjectAndDescendants}
		for _, subject := range subjects {
			if _, ok = groups[subject]; ok {
				return yt.ActionAllow
			}
		}
	}
	//Skip descendants ACL
	//2->{yt.ActionAllow, yt.InheritanceModeDescendantsOnly}
	//3->{yt.ActionAllow, yt.InheritanceModeImmediateDescendantsOnly}
	//6->{yt.ActionDeny, yt.InheritanceModeDescendantsOnly}
	//7->{yt.ActionDeny, yt.InheritanceModeImmediateDescendantsOnly}
	return yt.ActionDeny
}

func getUserBanned(ctx context.Context, cluster, subject string, ytClient yt.Client) (bool, error) {
	key := BannedCacheKey{Cluster: cluster, Subject: subject}
	if banned, ok := Cache.BannedLRU.Get(key); ok {
		return banned, nil
	}
	banned, err := readUserBanned(ctx, cluster, subject, ytClient)
	if err != nil {
		return banned, err
	}
	// A missing user is cached as banned: a user created later stays denied until the entry expires.
	Cache.BannedLRU.Add(key, banned)
	return banned, nil
}

// readUserBanned reports a user missing on the cluster as banned.
func readUserBanned(ctx context.Context, cluster, subject string, ytClient yt.Client) (bool, error) {
	if ytClient == nil {
		return false, fmt.Errorf("client for cluster %q is unavailable", cluster)
	}
	path := ypath.Path("//sys/users").Child(ypath.EscapeLiteral(subject)).Attr("banned")
	var banned bool
	err := ytClient.GetNode(ctx, path, &banned, &yt.GetNodeOptions{
		MasterReadOptions: &yt.MasterReadOptions{ReadFrom: yt.ReadFromCache},
	})
	if yterrors.ContainsResolveError(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read banned attribute for user %q on cluster %q: %w", subject, cluster, err)
	}
	return banned, nil
}

func BulkCheckACL(ctx context.Context, req bac_lib.CheckACLRequest, actor string) (result []yt.SecurityAction, err error) {
	result = []yt.SecurityAction{} // Initialize empty slise to avoid serialization to null
	if req.Permission == "" {
		req.Permission = yt.PermissionRead
	}
	if req.Permission != yt.PermissionRead && req.Permission != yt.PermissionWrite {
		return nil, fmt.Errorf("unsupported permission %q", req.Permission)
	}
	if req.Subject == "" {
		return nil, fmt.Errorf("subject cannot be empty")
	}
	metrics := ActorMetrics{}
	aclCache := Cache.Get(req.Cluster)
	if aclCache == nil {
		err = fmt.Errorf("unknown cluster %s", req.Cluster)
		return
	}
	if req.Permission == yt.PermissionWrite && aclCache.ACLDump.WriteACL == nil {
		return nil, fmt.Errorf("ACL dump for cluster %s does not contain write permissions", req.Cluster)
	}

	banned, err := getUserBanned(ctx, req.Cluster, req.Subject, aclCache.YtClient)
	if err != nil {
		metrics.FailChecks += 1
		Metrics.Update(actor, metrics)
		for range req.Paths {
			result = append(result, yt.SecurityAction("error"))
		}
		return result, nil
	}
	if banned {
		for range req.Paths {
			result = append(result, yt.ActionDeny)
		}
		return
	}

	path2hash := make(map[string]string)
	hash2ACL := make(map[string]ACL)
	hash2action := make(map[string]yt.SecurityAction)
	var groups Groups
	if aclCache.UsersExport != nil {
		groups = aclCache.UsersExport[req.Subject]
		if groups == nil {
			for range req.Paths {
				result = append(result, yt.ActionDeny)
			}
			return
		}
		if _, isSuperuser := groups["superusers"]; isSuperuser {
			for range req.Paths {
				result = append(result, yt.ActionAllow)
			}
			return
		}
	}
	for _, path := range req.Paths {
		var compressedACL CompressedACL
		compressedACL, err = getCompressedACL(aclCache.ACLDump, path, req.Permission)
		if err != nil {
			return
		}
		hash := Hash(compressedACL)
		path2hash[path] = hash
		lruKey := LRUCacheKey{
			Version:    aclCache.Version,
			Subject:    req.Subject,
			Permission: req.Permission,
			ACLHash:    hash,
		}
		if groups != nil {
			metrics.SuccessChecks += 1
			hash2action[hash] = CheckCompressedACLLocal(groups, compressedACL)
		} else if action, ok := Cache.ACLLRU.Get(lruKey); ok {
			metrics.SuccessChecks += 1
			metrics.CacheHit += 1
			hash2action[hash] = action
		} else {
			acl := unpackACL(compressedACL, req.Permission)
			hash2ACL[hash] = acl
		}
	}
	results := ParallelCheckPermissionByACL(ctx, aclCache.YtClient, &hash2ACL, req.Subject, req.Permission)
	for range len(hash2ACL) {
		answer := <-results
		if answer.Err != nil {
			metrics.FailChecks += 1
			hash2action[answer.Hash] = yt.SecurityAction("error")
			continue
		}
		hash2action[answer.Hash] = answer.Action
		lruKey := LRUCacheKey{
			Version:    aclCache.Version,
			Subject:    req.Subject,
			Permission: req.Permission,
			ACLHash:    answer.Hash,
		}
		metrics.SuccessChecks += 1
		Cache.ACLLRU.Add(lruKey, answer.Action)
	}
	Metrics.Update(actor, metrics)
	for _, path := range req.Paths {
		result = append(result, hash2action[path2hash[path]])
	}
	return
}

type ParallelCheckPermissionByACLResult struct {
	Hash   string
	Action yt.SecurityAction
	Err    error
}

func ParallelCheckPermissionByACL(ctx context.Context, ytClient yt.Client, hash2ACL *map[string]ACL, subject string, permission yt.Permission) (result chan (ParallelCheckPermissionByACLResult)) {
	result = make(chan ParallelCheckPermissionByACLResult)
	for hash, acl := range *hash2ACL {
		go func() {
			options := yt.CheckPermissionByACLOptions{
				MasterReadOptions: &yt.MasterReadOptions{
					ReadFrom: yt.ReadFromCache,
				},
			}
			ret, err := ytClient.CheckPermissionByACL(ctx, subject, permission, acl, &options)
			if err != nil {
				result <- ParallelCheckPermissionByACLResult{
					Hash:   hash,
					Action: yt.ActionDeny,
					Err:    err,
				}
			} else {
				result <- ParallelCheckPermissionByACLResult{
					Hash:   hash,
					Action: ret.Action,
					Err:    nil,
				}
			}
		}()
	}
	return
}

func EvolveCompressedACL(compressedACL CompressedACL, depth int) (CompressedACL, error) {
	if depth == 0 || compressedACL == nil {
		return compressedACL, nil
	}

	evolutionMap := make(map[yt.InheritanceMode]yt.InheritanceMode)
	if depth == 1 {
		evolutionMap = inheritanceModeEvolutionMap
	} else {
		for key, value := range inheritanceModeEvolutionMap {
			evolutionMap[key] = evoluteInheritanceMode(inheritanceModeEvolutionMap, value)
		}
	}

	newCompressedACL := CompressedACL{}
	for inheritanceModeIndex, subjects := range compressedACL {
		action, inheritanceMode := IndexToACL(inheritanceModeIndex)
		newInheritanceMode := evoluteInheritanceMode(evolutionMap, inheritanceMode)
		if newInheritanceMode != yt.InheritanceModeNone {
			index := ACLToIndex(action, newInheritanceMode)
			newCompressedACL[index] = append(newCompressedACL[index], subjects...)
		}
	}
	return newCompressedACL, nil
}

func getCompressedACL(ACL *ACLDump, path string, permission yt.Permission) (CompressedACL, error) {
	currentRoot := ACL
	lastNonTrivial := ACL.GetACL(permission)
	depthFromLast := 0
	for _, part := range cypresspath.Components(path) {
		depthFromLast += 1
		if currentRoot != nil {
			currentRoot = currentRoot.Paths[part]
			if currentRoot != nil {
				currentACL := currentRoot.GetACL(permission)
				if currentACL != nil {
					lastNonTrivial = currentACL
					depthFromLast = 0
				}
			}
		}
	}
	return EvolveCompressedACL(lastNonTrivial, depthFromLast)
}

func unpackACL(compressedACL CompressedACL, permission yt.Permission) (result ACL) {
	for aclIndex, subjects := range compressedACL {
		action, inheritanceMode := IndexToACL(aclIndex)
		result = append(result, yt.ACE{
			Action:          yt.SecurityAction(action),
			Subjects:        subjects,
			Permissions:     []string{permission},
			InheritanceMode: inheritanceMode,
		})
	}
	return
}

func ClickHouseCheckACL(w http.ResponseWriter, httpReq *http.Request) (result []bac_lib.ClickHouseDictResponse, err error) {
	//TODO: check access
	var requests []bac_lib.ClickHouseDictRequest
	requests, err = ReadClickhouseDictRequest(httpReq.Body)
	if err != nil {
		return
	}
	groupedRequests := make(map[string]map[string][]string)
	for _, request := range requests {
		if _, ok := groupedRequests[request.Cluster]; !ok {
			groupedRequests[request.Cluster] = make(map[string][]string)
		}
		groupedRequests[request.Cluster][request.Subject] = append(groupedRequests[request.Cluster][request.Subject], request.Path)
	}
	for cluster, subjectAndPath := range groupedRequests {
		for subject, paths := range subjectAndPath {
			checkACLReq := bac_lib.CheckACLRequest{
				Cluster: cluster,
				Subject: subject,
				Paths:   paths,
			}
			var checkResult []yt.SecurityAction
			checkResult, err = BulkCheckACL(httpReq.Context(), checkACLReq, "clickhouse/"+subject)
			if err != nil {
				return
			}
			for i, action := range checkResult {
				response := bac_lib.ClickHouseDictResponse{
					Cluster: cluster,
					Subject: subject,
					Path:    paths[i],
					Action:  string(action),
				}
				result = append(result, response)
			}
		}
	}
	return
}
