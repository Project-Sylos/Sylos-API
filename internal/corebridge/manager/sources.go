package manager

import (
	"context"
	"strings"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/services"
	fstypes "github.com/Project-Sylos/Sylos-FS/pkg/types"
)

func (m *Manager) ListSources(ctx context.Context) ([]corebridge.Source, error) {
	sources, err := m.serviceMgr.ListSources(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]corebridge.Source, len(sources))
	for i, s := range sources {
		result[i] = corebridge.Source{
			ID:          s.ID,
			DisplayName: s.DisplayName,
			Type:        s.Type,
			Metadata:    s.Metadata,
		}
	}
	return result, nil
}

func (m *Manager) ListChildren(ctx context.Context, req corebridge.ListChildrenRequest) (corebridge.ListChildrenResponse, error) {
	svcReq := services.ListChildrenRequest{
		ServiceID:    req.ServiceID,
		Identifier:   req.Identifier,
		Role:         req.Role,
		ConnectionID: req.ConnectionID,
		RootType:     req.RootType,
		DriveID:      req.DriveID,
		Offset:       req.Offset,
		Limit:        req.Limit,
		FoldersOnly:  req.FoldersOnly,
	}
	result, pagination, err := m.serviceMgr.ListChildren(ctx, svcReq)
	if err != nil {
		return corebridge.ListChildrenResponse{}, err
	}
	return corebridge.ListChildrenResponse{
		Folders: result.Folders,
		Files:   result.Files,
		Pagination: corebridge.PaginationInfo{
			Offset:       pagination.Offset,
			Limit:        pagination.Limit,
			Total:        &pagination.Total,
			TotalFolders: pagination.TotalFolders,
			TotalFiles:   pagination.TotalFiles,
			HasMore:      pagination.HasMore,
		},
	}, nil
}

func (m *Manager) ListDrives(ctx context.Context, serviceID string) ([]corebridge.DriveInfo, error) {
	return m.serviceMgr.FS.ListDrives(ctx, serviceID)
}

func (m *Manager) GetHomeFolder(ctx context.Context, serviceID string) (corebridge.FolderDescriptor, error) {
	folder, err := m.serviceMgr.FS.GetHomeFolder(ctx, serviceID)
	if err != nil {
		return corebridge.FolderDescriptor{}, err
	}
	return folderDescriptorFromFS(folder), nil
}

func (m *Manager) GetStorageInfo(ctx context.Context, req corebridge.GetStorageInfoRequest) (corebridge.StorageInfo, error) {
	if id := strings.TrimSpace(req.MigrationID); id != "" {
		// Cloud connections live only in the FS manager process map. After restart
		// they are gone until rehydrate; storage must not skip that step the way
		// DB-only status/review paths do.
		if err := m.ensureFSAdaptersRehydrated(id); err != nil {
			m.logger.Warn().Err(err).Str("migration_id", id).Msg("storage info: rehydrate before GetStorageInfo")
		}
	}
	return m.serviceMgr.GetStorageInfo(ctx, req)
}

func (m *Manager) MountDrive(ctx context.Context, serviceID string, req corebridge.MountDriveRequest) (corebridge.DriveInfo, error) {
	return m.serviceMgr.MountDrive(ctx, serviceID, req)
}

func (m *Manager) CreateBrowseFolder(ctx context.Context, serviceID string, req corebridge.CreateBrowseFolderRequest) (corebridge.FolderDescriptor, error) {
	folder, err := m.serviceMgr.CreateBrowseFolder(ctx, serviceID, req)
	if err != nil {
		return corebridge.FolderDescriptor{}, err
	}
	return folderDescriptorFromFS(folder), nil
}

func (m *Manager) DeleteBrowseNodes(ctx context.Context, serviceID string, req corebridge.DeleteBrowseNodesRequest) (corebridge.DeleteBrowseNodesResponse, error) {
	return m.serviceMgr.DeleteBrowseNodes(ctx, serviceID, req)
}

func folderDescriptorFromFS(folder fstypes.Folder) corebridge.FolderDescriptor {
	return corebridge.FolderDescriptor{
		ID:           folder.ServiceID,
		ParentID:     folder.ParentId,
		ParentPath:   folder.ParentPath,
		DisplayName:  folder.DisplayName,
		LocationPath: folder.LocationPath,
		LastUpdated:  folder.LastUpdated,
		DepthLevel:   folder.DepthLevel,
		Type:         folder.Type,
	}
}
