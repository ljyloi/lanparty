//go:build windows

package stream

import (
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	modUser32   = windows.NewLazySystemDLL("user32.dll")
	modGdi32    = windows.NewLazySystemDLL("gdi32.dll")
	modDwmapi   = windows.NewLazySystemDLL("dwmapi.dll")
	modKernel32 = windows.NewLazySystemDLL("kernel32.dll")
	modD3D11    = windows.NewLazySystemDLL("d3d11.dll")
	modOle32    = windows.NewLazySystemDLL("ole32.dll")

	procEnumDisplayMonitors    = modUser32.NewProc("EnumDisplayMonitors")
	procGetMonitorInfoW        = modUser32.NewProc("GetMonitorInfoW")
	procEnumWindows            = modUser32.NewProc("EnumWindows")
	procIsWindowVisible        = modUser32.NewProc("IsWindowVisible")
	procIsIconic               = modUser32.NewProc("IsIconic")
	procGetWindowTextLengthW   = modUser32.NewProc("GetWindowTextLengthW")
	procGetWindowTextW         = modUser32.NewProc("GetWindowTextW")
	procGetWindowThreadProcID  = modUser32.NewProc("GetWindowThreadProcessId")
	procGetWindowRect          = modUser32.NewProc("GetWindowRect")
	procGetClientRect          = modUser32.NewProc("GetClientRect")
	procGetWindowLongW         = modUser32.NewProc("GetWindowLongW")
	procGetDC                  = modUser32.NewProc("GetDC")
	procReleaseDC              = modUser32.NewProc("ReleaseDC")
	procPrintWindow            = modUser32.NewProc("PrintWindow")
	procCreateCompatibleDC     = modGdi32.NewProc("CreateCompatibleDC")
	procDeleteDC               = modGdi32.NewProc("DeleteDC")
	procCreateDIBSection       = modGdi32.NewProc("CreateDIBSection")
	procSelectObject           = modGdi32.NewProc("SelectObject")
	procDeleteObject           = modGdi32.NewProc("DeleteObject")
	procBitBlt                 = modGdi32.NewProc("BitBlt")
	procDwmGetWindowAttribute  = modDwmapi.NewProc("DwmGetWindowAttribute")
	procQueryFullProcImageName = modKernel32.NewProc("QueryFullProcessImageNameW")
	procD3D11CreateDevice      = modD3D11.NewProc("D3D11CreateDevice")
	procCoInitializeEx         = modOle32.NewProc("CoInitializeEx")
	procCoUninitialize         = modOle32.NewProc("CoUninitialize")
	procCoTaskMemFree          = modOle32.NewProc("CoTaskMemFree")
	procCoCreateInstance       = modOle32.NewProc("CoCreateInstance")
)

const (
	dwmwaCloaked        = 14
	gwlExStyle          = ^uintptr(19) // -20
	wsExToolWindow      = 0x00000080
	pwRenderFullContent = 0x00000002
	srccopy             = 0x00CC0020
	dibRGBColors        = 0
	biRGB               = 0
	monitorInfoPrimary  = 1
	coinitMultithreaded = 0x0
	dxgiErrorWaitTime   = 0x887A0027
	dxgiErrorAccessLost = 0x887A0026
	d3dDriverTypeHW     = 1
	d3d11SDKVersion     = 7
	d3d11UsageStaging   = 3
	d3d11CPUAccessRead  = 0x20000
	d3d11MapRead        = 1
)

type winRect struct {
	Left   int32
	Top    int32
	Right  int32
	Bottom int32
}

type monitorInfoExW struct {
	CbSize    uint32
	RcMonitor winRect
	RcWork    winRect
	DwFlags   uint32
	SzDevice  [32]uint16
}

type bitmapInfoHeader struct {
	BiSize          uint32
	BiWidth         int32
	BiHeight        int32
	BiPlanes        uint16
	BiBitCount      uint16
	BiCompression   uint32
	BiSizeImage     uint32
	BiXPelsPerMeter int32
	BiYPelsPerMeter int32
	BiClrUsed       uint32
	BiClrImportant  uint32
}

type bitmapInfo struct {
	BmiHeader bitmapInfoHeader
	BmiColors [3]uint32
}

type d3d11Texture2DDesc struct {
	Width          uint32
	Height         uint32
	MipLevels      uint32
	ArraySize      uint32
	Format         uint32
	SampleCount    uint32
	SampleQuality  uint32
	Usage          uint32
	BindFlags      uint32
	CPUAccessFlags uint32
	MiscFlags      uint32
}

type d3d11MappedSubresource struct {
	PData      uintptr
	RowPitch   uint32
	DepthPitch uint32
}

type dxgiOutduplFrameInfo struct {
	LastPresentTime           int64
	LastMouseUpdateTime       int64
	AccumulatedFrames         uint32
	RectsCoalesced            int32
	ProtectedContentMaskedOut int32
	PointerPositionX          int32
	PointerPositionY          int32
	PointerVisible            int32
	TotalMetadataBufferSize   uint32
	PointerShapeBufferSize    uint32
}

var (
	iidIDXGIDevice     = windows.GUID{Data1: 0x54ec77fa, Data2: 0x1377, Data3: 0x44e6, Data4: [8]byte{0x8c, 0x32, 0x88, 0xfd, 0x5f, 0x44, 0xc8, 0x4c}}
	iidIDXGIOutput1    = windows.GUID{Data1: 0x00cddea8, Data2: 0x939b, Data3: 0x4b83, Data4: [8]byte{0xa3, 0x40, 0xa6, 0x85, 0x22, 0x66, 0x66, 0xcc}}
	iidID3D11Texture2D = windows.GUID{Data1: 0x6f15aaf2, Data2: 0xd208, Data3: 0x4e89, Data4: [8]byte{0x9a, 0xb4, 0x48, 0x95, 0x35, 0xd3, 0x4f, 0x9c}}
)

// cPtr converts an unmanaged native Win32/COM memory address into unsafe.Pointer.
// Only ever call this with native C/COM addresses returned by Windows APIs (never Go pointers).
func cPtr(addr uintptr) unsafe.Pointer {
	return *(*unsafe.Pointer)(unsafe.Pointer(&addr))
}

func comVtblCall(obj uintptr, methodIdx uintptr, args ...uintptr) uintptr {
	vtbl := *(*uintptr)(cPtr(obj))
	fn := *(*uintptr)(unsafe.Add(cPtr(vtbl), methodIdx*unsafe.Sizeof(uintptr(0))))
	all := make([]uintptr, 0, len(args)+1)
	all = append(all, obj)
	all = append(all, args...)
	ret, _, _ := syscall.SyscallN(fn, all...)
	return ret
}

func comRelease(obj uintptr) {
	if obj != 0 {
		comVtblCall(obj, 2)
	}
}

func comQueryInterface(obj uintptr, iid *windows.GUID) (uintptr, error) {
	var out uintptr
	hr := comVtblCall(obj, 0, uintptr(unsafe.Pointer(iid)), uintptr(unsafe.Pointer(&out)))
	if int32(hr) < 0 {
		return 0, fmt.Errorf("QueryInterface failed: 0x%08x", uint32(hr))
	}
	return out, nil
}

type dxgiOutputDesc struct {
	DeviceName         [32]uint16
	DesktopCoordinates winRect
	AttachedToDesktop  int32
	Rotation           int32
	Monitor            uintptr
}

var (
	enumTargetsMu   sync.Mutex
	enumTargetsOnce sync.Once
	enumMonCB       uintptr
	enumWinCB       uintptr
	enumMonIdx      int
	enumMonitors    []CaptureTarget
	enumWindows     []CaptureTarget
	enumSelfPID     uint32
)

func initEnumTargetCallbacks() {
	enumTargetsOnce.Do(func() {
		enumMonCB = syscall.NewCallback(func(hMon uintptr, _ uintptr, _ uintptr, _ uintptr) uintptr {
			var mi monitorInfoExW
			mi.CbSize = uint32(unsafe.Sizeof(mi))
			r, _, _ := procGetMonitorInfoW.Call(hMon, uintptr(unsafe.Pointer(&mi)))
			if r == 0 {
				return 1
			}
			enumMonIdx++
			w := int(mi.RcMonitor.Right - mi.RcMonitor.Left)
			h := int(mi.RcMonitor.Bottom - mi.RcMonitor.Top)
			primary := (mi.DwFlags & monitorInfoPrimary) != 0
			label := fmt.Sprintf("显示器 %d", enumMonIdx)
			if primary {
				label += "（主屏）"
			}
			enumMonitors = append(enumMonitors, CaptureTarget{
				ID:        fmt.Sprintf("monitor:%d:%d:%d:%d:%d", enumMonIdx-1, mi.RcMonitor.Left, mi.RcMonitor.Top, w, h),
				Kind:      "monitor",
				Title:     label,
				Width:     w,
				Height:    h,
				IsPrimary: primary,
			})
			return 1
		})

		enumWinCB = syscall.NewCallback(func(hwnd uintptr, _ uintptr) uintptr {
			vis, _, _ := procIsWindowVisible.Call(hwnd)
			if vis == 0 {
				return 1
			}
			iconic, _, _ := procIsIconic.Call(hwnd)
			if iconic != 0 {
				return 1
			}
			exStyle, _, _ := procGetWindowLongW.Call(hwnd, gwlExStyle)
			if (exStyle & wsExToolWindow) != 0 {
				return 1
			}
			var cloaked uint32
			hr, _, _ := procDwmGetWindowAttribute.Call(hwnd, dwmwaCloaked, uintptr(unsafe.Pointer(&cloaked)), unsafe.Sizeof(cloaked))
			if hr == 0 && cloaked != 0 {
				return 1
			}
			titleLen, _, _ := procGetWindowTextLengthW.Call(hwnd)
			if titleLen == 0 || titleLen > 512 {
				return 1
			}
			var rc winRect
			r, _, _ := procGetWindowRect.Call(hwnd, uintptr(unsafe.Pointer(&rc)))
			if r == 0 {
				return 1
			}
			w := int(rc.Right - rc.Left)
			h := int(rc.Bottom - rc.Top)
			if w < 200 || h < 150 {
				return 1
			}
			var pid uint32
			_, _, _ = procGetWindowThreadProcID.Call(hwnd, uintptr(unsafe.Pointer(&pid)))
			if pid == 0 || pid == enumSelfPID {
				return 1
			}
			buf := make([]uint16, titleLen+1)
			_, _, _ = procGetWindowTextW.Call(hwnd, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
			title := strings.TrimSpace(syscall.UTF16ToString(buf))
			if title == "" {
				return 1
			}
			procName := lookupProcessBaseName(pid)
			enumWindows = append(enumWindows, CaptureTarget{
				ID:          fmt.Sprintf("window:%d", hwnd),
				Kind:        "window",
				Title:       title,
				ProcessName: procName,
				PID:         pid,
				Width:       w,
				Height:      h,
			})
			return 1
		})
	})
}

// enumWindowsCaptureTargets enumerates physical displays and visible non-cloaked top-level application/game windows.
func enumWindowsCaptureTargets() []CaptureTarget {
	initEnumTargetCallbacks()

	enumTargetsMu.Lock()
	enumMonIdx = 0
	enumMonitors = nil
	enumWindows = nil
	enumSelfPID = windows.GetCurrentProcessId()

	_, _, _ = procEnumDisplayMonitors.Call(0, 0, enumMonCB, 0)
	_, _, _ = procEnumWindows.Call(enumWinCB, 0)

	monitors := append([]CaptureTarget(nil), enumMonitors...)
	winList := append([]CaptureTarget(nil), enumWindows...)
	enumMonitors = nil
	enumWindows = nil
	enumTargetsMu.Unlock()

	sort.Slice(monitors, func(i, j int) bool {
		if monitors[i].IsPrimary != monitors[j].IsPrimary {
			return monitors[i].IsPrimary
		}
		return monitors[i].ID < monitors[j].ID
	})

	targets := make([]CaptureTarget, 0, len(monitors)+len(winList)+1)
	targets = append(targets, monitors...)
	targets = append(targets, winList...)
	targets = append(targets, SyntheticCaptureTarget())
	return targets
}

func lookupProcessBaseName(pid uint32) string {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil || h == 0 {
		return ""
	}
	defer windows.CloseHandle(h)

	var buf [windows.MAX_PATH]uint16
	size := uint32(len(buf))
	r, _, _ := procQueryFullProcImageName.Call(uintptr(h), 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&size)))
	if r == 0 || size == 0 {
		return ""
	}
	full := syscall.UTF16ToString(buf[:size])
	return filepath.Base(full)
}

// winFrameCapturer captures live BGRA frames from either a physical display (DXGI Output Duplication
// with BitBlt fallback) or a specific game/application window (PrintWindow PW_RENDERFULLCONTENT).
type winFrameCapturer struct {
	kind   string // "monitor" | "window"
	hwnd   uintptr
	monIdx int
	monX   int
	monY   int
	monW   int
	monH   int

	// DXGI Output Duplication state (monitor mode).
	dxgiOK         bool
	d3dDevice      uintptr
	d3dCtx         uintptr
	dupl           uintptr
	stagingTex     uintptr
	stagingW       int
	stagingH       int
	stagingFmt     uint32
	lastDXGIRetry  time.Time
	dxgiRetryDelay time.Duration

	// GDI DIB fallback / PrintWindow state.
	memDC  uintptr
	dibBmp uintptr
	oldBmp uintptr
	dibPtr uintptr
	dibW   int
	dibH   int

	lastBGRA   []byte
	lastW      int
	lastH      int
	lastStride int
}

func newWinFrameCapturer(sourceID, sourceKind string) (*winFrameCapturer, error) {
	c := &winFrameCapturer{kind: sourceKind}
	switch {
	case strings.HasPrefix(sourceID, "window:"):
		c.kind = "window"
		v, err := strconv.ParseUint(strings.TrimPrefix(sourceID, "window:"), 10, 64)
		if err != nil || v == 0 {
			return nil, fmt.Errorf("invalid window handle %q", sourceID)
		}
		c.hwnd = uintptr(v)
	case strings.HasPrefix(sourceID, "monitor:"):
		c.kind = "monitor"
		parts := strings.Split(strings.TrimPrefix(sourceID, "monitor:"), ":")
		if len(parts) >= 5 {
			c.monIdx, _ = strconv.Atoi(parts[0])
			c.monX, _ = strconv.Atoi(parts[1])
			c.monY, _ = strconv.Atoi(parts[2])
			c.monW, _ = strconv.Atoi(parts[3])
			c.monH, _ = strconv.Atoi(parts[4])
		}
		_ = c.initDXGI()
	default:
		return nil, fmt.Errorf("unsupported capture source %q", sourceID)
	}
	return c, nil
}

func (c *winFrameCapturer) initDXGI() error {
	var dev, ctx uintptr
	hr, _, _ := procD3D11CreateDevice.Call(
		0,
		d3dDriverTypeHW,
		0,
		0,
		0,
		0,
		d3d11SDKVersion,
		uintptr(unsafe.Pointer(&dev)),
		0,
		uintptr(unsafe.Pointer(&ctx)),
	)
	if int32(hr) < 0 || dev == 0 || ctx == 0 {
		return fmt.Errorf("D3D11CreateDevice failed: 0x%08x", uint32(hr))
	}

	dxgiDev, err := comQueryInterface(dev, &iidIDXGIDevice)
	if err != nil {
		comRelease(ctx)
		comRelease(dev)
		return err
	}
	defer comRelease(dxgiDev)

	var adapter uintptr
	hr2 := comVtblCall(dxgiDev, 7, uintptr(unsafe.Pointer(&adapter)))
	if int32(hr2) < 0 || adapter == 0 {
		comRelease(ctx)
		comRelease(dev)
		return fmt.Errorf("IDXGIDevice::GetAdapter failed: 0x%08x", uint32(hr2))
	}
	defer comRelease(adapter)

	// Match exact DXGI output by DesktopCoordinates (EnumDisplayMonitors order can differ from DXGI connector order).
	var output uintptr
	var fallbackOutput uintptr
	for i := uintptr(0); i < 16; i++ {
		var cand uintptr
		hrOut := comVtblCall(adapter, 7, i, uintptr(unsafe.Pointer(&cand)))
		if int32(hrOut) < 0 || cand == 0 {
			break
		}
		var desc dxgiOutputDesc
		// IDXGIOutput::GetDesc = slot 7
		if int32(comVtblCall(cand, 7, uintptr(unsafe.Pointer(&desc)))) >= 0 && c.monW > 0 && c.monH > 0 {
			dw := int(desc.DesktopCoordinates.Right - desc.DesktopCoordinates.Left)
			dh := int(desc.DesktopCoordinates.Bottom - desc.DesktopCoordinates.Top)
			if int(desc.DesktopCoordinates.Left) == c.monX && int(desc.DesktopCoordinates.Top) == c.monY && dw == c.monW && dh == c.monH {
				output = cand
				break
			}
		}
		if i == uintptr(c.monIdx) || (fallbackOutput == 0 && i == 0) {
			if fallbackOutput != 0 {
				comRelease(fallbackOutput)
			}
			fallbackOutput = cand
		} else {
			comRelease(cand)
		}
	}
	if output == 0 && (c.monW <= 0 || c.monH <= 0) {
		output = fallbackOutput
		fallbackOutput = 0
	}
	if fallbackOutput != 0 {
		comRelease(fallbackOutput)
	}
	if output == 0 {
		comRelease(ctx)
		comRelease(dev)
		return errors.New("IDXGIAdapter::EnumOutputs found no matching display")
	}
	defer comRelease(output)

	output1, err := comQueryInterface(output, &iidIDXGIOutput1)
	if err != nil {
		comRelease(ctx)
		comRelease(dev)
		return err
	}
	defer comRelease(output1)

	var dupl uintptr
	hr4 := comVtblCall(output1, 22, dev, uintptr(unsafe.Pointer(&dupl)))
	if int32(hr4) < 0 || dupl == 0 {
		comRelease(ctx)
		comRelease(dev)
		return fmt.Errorf("IDXGIOutput1::DuplicateOutput failed: 0x%08x", uint32(hr4))
	}

	c.d3dDevice = dev
	c.d3dCtx = ctx
	c.dupl = dupl
	c.dxgiOK = true
	return nil
}

func (c *winFrameCapturer) releaseDXGI() {
	comRelease(c.stagingTex)
	comRelease(c.dupl)
	comRelease(c.d3dCtx)
	comRelease(c.d3dDevice)
	c.stagingTex = 0
	c.dupl = 0
	c.d3dCtx = 0
	c.d3dDevice = 0
	c.stagingW = 0
	c.stagingH = 0
	c.dxgiOK = false
}

func (c *winFrameCapturer) ensureDIB(w, h int) error {
	if c.memDC != 0 && c.dibBmp != 0 && c.dibW == w && c.dibH == h {
		return nil
	}
	c.releaseDIB()

	screenDC, _, _ := procGetDC.Call(0)
	memDC, _, _ := procCreateCompatibleDC.Call(screenDC)
	_, _, _ = procReleaseDC.Call(0, screenDC)
	if memDC == 0 {
		return errors.New("CreateCompatibleDC failed")
	}

	var bi bitmapInfo
	bi.BmiHeader.BiSize = uint32(unsafe.Sizeof(bi.BmiHeader))
	bi.BmiHeader.BiWidth = int32(w)
	bi.BmiHeader.BiHeight = -int32(h) // negative height = top-down BGRA bitmap
	bi.BmiHeader.BiPlanes = 1
	bi.BmiHeader.BiBitCount = 32
	bi.BmiHeader.BiCompression = biRGB

	var bits uintptr
	bmp, _, _ := procCreateDIBSection.Call(memDC, uintptr(unsafe.Pointer(&bi)), dibRGBColors, uintptr(unsafe.Pointer(&bits)), 0, 0)
	if bmp == 0 || bits == 0 {
		_, _, _ = procDeleteDC.Call(memDC)
		return errors.New("CreateDIBSection failed")
	}
	old, _, _ := procSelectObject.Call(memDC, bmp)

	c.memDC = memDC
	c.dibBmp = bmp
	c.oldBmp = old
	c.dibPtr = bits
	c.dibW = w
	c.dibH = h
	return nil
}

func (c *winFrameCapturer) releaseDIB() {
	if c.memDC != 0 {
		if c.oldBmp != 0 {
			_, _, _ = procSelectObject.Call(c.memDC, c.oldBmp)
		}
		if c.dibBmp != 0 {
			_, _, _ = procDeleteObject.Call(c.dibBmp)
		}
		_, _, _ = procDeleteDC.Call(c.memDC)
	}
	c.memDC = 0
	c.dibBmp = 0
	c.oldBmp = 0
	c.dibPtr = 0
	c.dibW = 0
	c.dibH = 0
}

// CaptureBGRA captures the latest top-down BGRA framebuffer.
// If the desktop hasn't changed since the previous DXGI frame, returns the last captured frame
// cleanly so constant-framerate encoding stays smooth without stalling.
func (c *winFrameCapturer) CaptureBGRA() (bgra []byte, width, height, stride int, err error) {
	if c.kind == "monitor" && !c.dxgiOK {
		delay := c.dxgiRetryDelay
		if delay <= 0 {
			delay = 2 * time.Second
		}
		if c.lastDXGIRetry.IsZero() || time.Since(c.lastDXGIRetry) >= delay {
			c.lastDXGIRetry = time.Now()
			if c.initDXGI() == nil {
				c.dxgiRetryDelay = 2 * time.Second
			} else if c.dxgiRetryDelay < 10*time.Second {
				c.dxgiRetryDelay = delay * 2
			}
		}
	}
	if c.kind == "monitor" && c.dxgiOK {
		b, w, h, s, dxErr := c.captureDXGI()
		if dxErr == nil {
			if len(b) > 0 {
				return b, w, h, s, nil
			}
			// Initial DXGI_ERROR_WAIT_TIMEOUT or cursor-only update before first DWM present:
			// seed one frame via GDI BitBlt without tearing down healthy DXGI duplication.
			return c.captureMonitorGDI()
		}
		// If DXGI lost access (UAC, fullscreen/MPO video switch, RDP), tear down and fall back to BitBlt
		// temporarily, then retry DXGI automatically after backoff.
		c.releaseDXGI()
		c.lastDXGIRetry = time.Now()
		c.dxgiRetryDelay = 2 * time.Second
	}
	if c.kind == "window" {
		return c.captureWindowGDI()
	}
	return c.captureMonitorGDI()
}

func (c *winFrameCapturer) captureDXGI() ([]byte, int, int, int, error) {
	var frameInfo dxgiOutduplFrameInfo
	var res uintptr
	hr := comVtblCall(c.dupl, 8, 16, uintptr(unsafe.Pointer(&frameInfo)), uintptr(unsafe.Pointer(&res)))
	if uint32(hr) == dxgiErrorWaitTime {
		if len(c.lastBGRA) > 0 {
			return c.lastBGRA, c.lastW, c.lastH, c.lastStride, nil
		}
		return nil, 0, 0, 0, nil
	}
	if int32(hr) < 0 || res == 0 {
		return nil, 0, 0, 0, fmt.Errorf("AcquireNextFrame failed: 0x%08x", uint32(hr))
	}
	defer func() {
		comRelease(res)
		comVtblCall(c.dupl, 14) // IDXGIOutputDuplication::ReleaseFrame
	}()

	// Cursor-only metadata update (no new desktop image): reuse last captured frame cleanly
	// instead of reading back an unchanged or uninitialized texture.
	if frameInfo.LastPresentTime == 0 && frameInfo.AccumulatedFrames == 0 {
		if len(c.lastBGRA) > 0 {
			return c.lastBGRA, c.lastW, c.lastH, c.lastStride, nil
		}
		return nil, 0, 0, 0, nil
	}

	srcTex, err := comQueryInterface(res, &iidID3D11Texture2D)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer comRelease(srcTex)

	var desc d3d11Texture2DDesc
	comVtblCall(srcTex, 10, uintptr(unsafe.Pointer(&desc)))
	w, h := int(desc.Width), int(desc.Height)
	if w <= 0 || h <= 0 {
		return nil, 0, 0, 0, errors.New("empty DXGI frame dimensions")
	}
	// Only copy 8-bit BGRA/BGRX textures directly; HDR (FP16/10-bit) falls back to SDR GDI capture cleanly.
	if desc.Format != 87 && desc.Format != 88 {
		return nil, 0, 0, 0, fmt.Errorf("unsupported DXGI surface format %d (HDR fallback)", desc.Format)
	}

	if c.stagingTex == 0 || c.stagingW != w || c.stagingH != h || c.stagingFmt != desc.Format {
		comRelease(c.stagingTex)
		c.stagingTex = 0
		stageDesc := desc
		stageDesc.Usage = d3d11UsageStaging
		stageDesc.BindFlags = 0
		stageDesc.CPUAccessFlags = d3d11CPUAccessRead
		stageDesc.MiscFlags = 0
		var st uintptr
		hrCreate := comVtblCall(c.d3dDevice, 5, uintptr(unsafe.Pointer(&stageDesc)), 0, uintptr(unsafe.Pointer(&st)))
		if int32(hrCreate) < 0 || st == 0 {
			return nil, 0, 0, 0, fmt.Errorf("CreateTexture2D staging failed: 0x%08x", uint32(hrCreate))
		}
		c.stagingTex = st
		c.stagingW = w
		c.stagingH = h
		c.stagingFmt = desc.Format
	}

	// ID3D11DeviceContext::CopyResource (vtable 47) + Map (14) + Unmap (15).
	comVtblCall(c.d3dCtx, 47, c.stagingTex, srcTex)

	var mapped d3d11MappedSubresource
	hrMap := comVtblCall(c.d3dCtx, 14, c.stagingTex, 0, d3d11MapRead, 0, uintptr(unsafe.Pointer(&mapped)))
	if int32(hrMap) < 0 || mapped.PData == 0 {
		return nil, 0, 0, 0, fmt.Errorf("ID3D11DeviceContext::Map failed: 0x%08x", uint32(hrMap))
	}
	defer comVtblCall(c.d3dCtx, 15, c.stagingTex, 0)

	pitch := int(mapped.RowPitch)
	rowBytes := w * 4
	if pitch < rowBytes {
		return nil, 0, 0, 0, fmt.Errorf("DXGI row pitch %d < %d", pitch, rowBytes)
	}
	needed := h * rowBytes
	if cap(c.lastBGRA) < needed {
		c.lastBGRA = make([]byte, needed)
	} else {
		c.lastBGRA = c.lastBGRA[:needed]
	}

	srcBytes := unsafe.Slice((*byte)(cPtr(mapped.PData)), h*pitch)
	for y := 0; y < h; y++ {
		copy(c.lastBGRA[y*rowBytes:(y+1)*rowBytes], srcBytes[y*pitch:y*pitch+rowBytes])
	}
	c.lastW = w
	c.lastH = h
	c.lastStride = rowBytes
	return c.lastBGRA, w, h, rowBytes, nil
}

func (c *winFrameCapturer) captureWindowGDI() ([]byte, int, int, int, error) {
	if iconic, _, _ := procIsIconic.Call(c.hwnd); iconic != 0 {
		if len(c.lastBGRA) > 0 {
			return c.lastBGRA, c.lastW, c.lastH, c.lastStride, nil
		}
		return nil, 0, 0, 0, errors.New("target window minimized")
	}
	var rc winRect
	r, _, _ := procGetWindowRect.Call(c.hwnd, uintptr(unsafe.Pointer(&rc)))
	if r == 0 {
		return nil, 0, 0, 0, errors.New("target window closed")
	}
	w := int(rc.Right - rc.Left)
	h := int(rc.Bottom - rc.Top)
	if w < 16 || h < 16 {
		if len(c.lastBGRA) > 0 {
			return c.lastBGRA, c.lastW, c.lastH, c.lastStride, nil
		}
		return nil, 0, 0, 0, errors.New("target window minimized")
	}
	if err := c.ensureDIB(w, h); err != nil {
		return nil, 0, 0, 0, err
	}
	ok, _, _ := procPrintWindow.Call(c.hwnd, c.memDC, pwRenderFullContent)
	if ok == 0 {
		// Fallback to direct BitBlt from window DC; never overwrite last valid frame with blank DIB on failure.
		srcDC, _, _ := procGetDC.Call(c.hwnd)
		var bltOK uintptr
		if srcDC != 0 {
			bltOK, _, _ = procBitBlt.Call(c.memDC, 0, 0, uintptr(w), uintptr(h), srcDC, 0, 0, srccopy)
			_, _, _ = procReleaseDC.Call(c.hwnd, srcDC)
		}
		if bltOK == 0 {
			if len(c.lastBGRA) > 0 {
				return c.lastBGRA, c.lastW, c.lastH, c.lastStride, nil
			}
			return nil, 0, 0, 0, errors.New("window capture failed")
		}
	}
	return c.copyFromDIB(w, h), w, h, w * 4, nil
}

func (c *winFrameCapturer) captureMonitorGDI() ([]byte, int, int, int, error) {
	w, h := c.monW, c.monH
	if w <= 0 || h <= 0 {
		w, h = 1920, 1080
	}
	if err := c.ensureDIB(w, h); err != nil {
		return nil, 0, 0, 0, err
	}
	screenDC, _, _ := procGetDC.Call(0)
	if screenDC == 0 {
		return nil, 0, 0, 0, errors.New("GetDC(screen) failed")
	}
	_, _, _ = procBitBlt.Call(c.memDC, 0, 0, uintptr(w), uintptr(h), screenDC, uintptr(c.monX), uintptr(c.monY), srccopy)
	_, _, _ = procReleaseDC.Call(0, screenDC)
	return c.copyFromDIB(w, h), w, h, w * 4, nil
}

func (c *winFrameCapturer) copyFromDIB(w, h int) []byte {
	needed := w * h * 4
	if cap(c.lastBGRA) < needed {
		c.lastBGRA = make([]byte, needed)
	} else {
		c.lastBGRA = c.lastBGRA[:needed]
	}
	src := unsafe.Slice((*byte)(cPtr(c.dibPtr)), needed)
	copy(c.lastBGRA, src)
	c.lastW = w
	c.lastH = h
	c.lastStride = w * 4
	return c.lastBGRA
}

func (c *winFrameCapturer) Close() {
	c.releaseDXGI()
	c.releaseDIB()
	runtime.KeepAlive(c)
}
